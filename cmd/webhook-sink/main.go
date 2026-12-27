// Command webhook-sink is a local webhook destination for trying go-webhooks by hand. It
// listens on 127.0.0.1, prints the port it bound on its first line, and prints one JSON
// line per request it receives.
//
//	webhook-sink --port 9000 --fail-first 2
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/coreyhaines31/go-webhooks/internal/sink"
)

func main() {
	var opts sink.Options
	flag.IntVar(&opts.Port, "port", 0, "port to listen on (0 picks a free one)")
	flag.IntVar(&opts.FailFirst, "fail-first", 0, "answer 500 to the first N requests, then 200")
	flag.IntVar(&opts.Status, "status", 0, "answer every request with this status")
	flag.Parse()

	opts.OnRequest = func(r sink.Request) {
		line, _ := json.Marshal(map[string]any{
			"status": r.Status,
			"path":   r.Path,
			"body":   strings.ToValidUTF8(string(r.Body), "�"),
		})
		fmt.Println(string(line))
	}
	s, err := sink.Start(opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	fmt.Println(s.Port())

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	s.Close()
}
