// Command go-webhooks is a small webhook relay. It receives webhooks over HTTP, stores each
// one in a local JSON Lines file, forwards it to the configured destinations with a few
// retries, and lists what it stored.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	webhooks "github.com/coreyhaines31/go-webhooks"
)

// Version is the relay's version.
const Version = "0.1.0"

// Exit codes.
const (
	exitOK    = 0
	exitError = 1 // the relay could not start or its server failed
	exitUsage = 2 // bad flags or settings
)

// shutdownGrace is how long a stopping relay waits for requests still being received.
const shutdownGrace = 10 * time.Second

type config struct {
	port      int
	listenAll bool
	to        []string
	dataDir   string
	token     string
}

type urlList []string

func (l *urlList) String() string     { return strings.Join(*l, ",") }
func (l *urlList) Set(v string) error { *l = append(*l, v); return nil }

// checkDestination says why a destination URL was refused, or returns "" when it is usable.
func checkDestination(raw string) string {
	var rest string
	switch {
	case strings.HasPrefix(raw, "http://"):
		rest = raw[len("http://"):]
	case strings.HasPrefix(raw, "https://"):
		rest = raw[len("https://"):]
	default:
		return "destination must start with http:// or https://: " + raw
	}
	if rest == "" || strings.HasPrefix(rest, "/") {
		return "destination has no host: " + raw
	}
	if _, err := url.Parse(raw); err != nil {
		return "destination is not a valid URL: " + raw
	}
	return ""
}

// parseConfig reads the flags and RELAY_TOKEN. When it returns done, the caller exits with
// code; that covers --help, --version and every usage error.
func parseConfig(args []string, lookupEnv func(string) (string, bool), stdout, stderr io.Writer) (cfg config, code int, done bool) {
	fs := flag.NewFlagSet("go-webhooks", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.IntVar(&cfg.port, "port", 8787, "port to listen on")
	fs.BoolVar(&cfg.listenAll, "listen-all", false, "listen on every IPv4 address instead of 127.0.0.1 only")
	fs.Var((*urlList)(&cfg.to), "to", "destination `URL` to forward each webhook to; repeat for more")
	fs.StringVar(&cfg.dataDir, "data-dir", "relay-data", "`directory` for webhooks.jsonl and deliveries.jsonl")
	fs.StringVar(&cfg.token, "token", "", "bearer token required to list stored webhooks (or set RELAY_TOKEN)")
	version := fs.Bool("version", false, "print the version and exit")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: go-webhooks [flags]\n\nReceives webhooks, stores them in --data-dir, and forwards them to every --to URL.\n\nFlags:\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return cfg, exitOK, true
		}
		return cfg, exitUsage, true
	}
	if *version {
		fmt.Fprintf(stdout, "go-webhooks %s\n", Version)
		return cfg, exitOK, true
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "error: unexpected argument %q\n", fs.Arg(0))
		return cfg, exitUsage, true
	}
	if cfg.port < 0 || cfg.port > 65535 {
		fmt.Fprintf(stderr, "error: --port must be from 0 to 65535, got %d\n", cfg.port)
		return cfg, exitUsage, true
	}
	for _, u := range cfg.to {
		if problem := checkDestination(u); problem != "" {
			fmt.Fprintf(stderr, "error: %s\n", problem)
			return cfg, exitUsage, true
		}
	}
	tokenSet := false
	fs.Visit(func(f *flag.Flag) { tokenSet = tokenSet || f.Name == "token" })
	if !tokenSet {
		cfg.token, tokenSet = lookupEnv("RELAY_TOKEN")
	}
	if tokenSet && cfg.token == "" {
		fmt.Fprintln(stderr, "error: --token / RELAY_TOKEN is set but empty")
		return cfg, exitUsage, true
	}
	return cfg, exitOK, false
}

// run starts the relay and blocks until ctx is done, then stops accepting requests, forwards
// anything still queued, and returns the exit code.
func run(ctx context.Context, args []string, lookupEnv func(string) (string, bool), stdout, stderr io.Writer) int {
	cfg, code, done := parseConfig(args, lookupEnv, stdout, stderr)
	if done {
		return code
	}
	if err := os.MkdirAll(cfg.dataDir, 0o700); err != nil {
		fmt.Fprintf(stderr, "error: could not create data directory %s: %v\n", cfg.dataDir, err)
		return exitError
	}
	store := &webhooks.Store{Dir: cfg.dataDir}
	count, _ := store.CountWebhooks()

	host := "127.0.0.1"
	if cfg.listenAll {
		host = "0.0.0.0"
	}
	ln, err := net.Listen("tcp4", net.JoinHostPort(host, strconv.Itoa(cfg.port)))
	if err != nil {
		fmt.Fprintf(stderr, "error: could not listen on %s:%d: %v\n", host, cfg.port, err)
		return exitError
	}
	port := ln.Addr().(*net.TCPAddr).Port

	log := &webhooks.Logger{W: stdout}
	log.Say(fmt.Sprintf("go-webhooks %s listening on http://%s:%d", Version, host, port))
	log.Say("storing webhooks in " + cfg.dataDir)
	if len(cfg.to) == 0 {
		log.Say("no destinations configured (--to URL); webhooks are stored only")
	}
	for _, u := range cfg.to {
		log.Say("forwarding to " + u)
	}
	if cfg.token == "" {
		log.Say("warning: no token set; anyone who can reach this port can list stored webhooks")
	}

	jobs := make(chan webhooks.Job, webhooks.QueueCapacity)
	app := &webhooks.App{
		Store:        store,
		Log:          log,
		Token:        cfg.token,
		Destinations: len(cfg.to),
		Jobs:         jobs,
		NextSeq:      uint64(count) + 1,
	}
	fwd := &webhooks.Forwarder{
		Client: webhooks.NewClient(webhooks.AttemptTimeout),
		Store:  store,
		Log:    log,
	}
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		fwd.Run(jobs, cfg.to)
	}()

	srv := &http.Server{
		Handler:           app,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	failed := false
	select {
	case <-ctx.Done():
	case err := <-served:
		fmt.Fprintf(stderr, "error: the HTTP server failed: %v\n", err)
		failed = true
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	if srv.Shutdown(shutdownCtx) != nil {
		srv.Close()
	}
	cancel()
	// No handler runs any more, so nothing else sends on jobs. The worker forwards anything
	// still queued, then stops.
	close(jobs)
	<-workerDone
	log.Say("stopped")
	if failed {
		return exitError
	}
	return exitOK
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
