//go:build unix

package main

// End-to-end tests for the built go-webhooks binary. Everything runs on 127.0.0.1: the relay
// and the destination sinks from internal/sink. Nothing touches the public internet.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	webhooks "github.com/coreyhaines31/go-webhooks"
	"github.com/coreyhaines31/go-webhooks/internal/sink"
)

const e2eToken = "e2e-token"

var binary string

// TestMain builds the relay once. When the tests run with -race, so does the binary.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "go-webhooks-e2e")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	binary = filepath.Join(dir, "go-webhooks")
	args := []string{"build", "-o", binary}
	if raceEnabled {
		args = append(args, "-race")
	}
	if out, err := exec.Command("go", append(args, ".")...).CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "could not build the relay: %v\n%s", err, out)
		os.RemoveAll(dir)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// syncBuffer collects a process's output while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

var client = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{Proxy: nil}}

func request(t *testing.T, method, url string, body []byte, headers map[string]string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, answer
}

func waitFor(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func readJSONL[T any](t *testing.T, path string) []T {
	t.Helper()
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []T
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var v T
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Fatalf("bad line in %s: %v", path, err)
		}
		out = append(out, v)
	}
	return out
}

// relay is a running relay process with its own data directory and captured output.
type relay struct {
	t       *testing.T
	cmd     *exec.Cmd
	out     *syncBuffer
	base    string
	dataDir string
	exited  chan struct{}
	code    int
}

var listening = regexp.MustCompile(`listening on (http://127\.0\.0\.1:\d+)\n`)

func startRelay(t *testing.T, dataDir string, destinations []string, token string) *relay {
	t.Helper()
	args := []string{"--port", "0", "--data-dir", dataDir}
	for _, d := range destinations {
		args = append(args, "--to", d)
	}
	r := &relay{t: t, out: &syncBuffer{}, dataDir: dataDir, exited: make(chan struct{})}
	r.cmd = exec.Command(binary, args...)
	r.cmd.Stdout, r.cmd.Stderr = r.out, r.out
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "RELAY_TOKEN=") {
			r.cmd.Env = append(r.cmd.Env, kv)
		}
	}
	if token != "" {
		r.cmd.Env = append(r.cmd.Env, "RELAY_TOKEN="+token)
	}
	if err := r.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		r.cmd.Wait()
		r.code = r.cmd.ProcessState.ExitCode()
		close(r.exited)
	}()
	t.Cleanup(func() { r.stop(syscall.SIGINT) })

	waitFor(t, "the relay to listen", func() bool {
		select {
		case <-r.exited:
			t.Fatalf("relay exited early:\n%s", r.out)
		default:
		}
		m := listening.FindStringSubmatch(r.out.String())
		if m == nil {
			return false
		}
		r.base = m[1]
		resp, err := client.Get(r.base + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	})
	return r
}

// stop signals the relay and returns its exit code.
func (r *relay) stop(sig os.Signal) int {
	select {
	case <-r.exited:
		return r.code
	default:
	}
	r.cmd.Process.Signal(sig)
	select {
	case <-r.exited:
	case <-time.After(15 * time.Second):
		r.cmd.Process.Kill()
		<-r.exited
		r.t.Errorf("relay did not stop on %v", sig)
	}
	if strings.Contains(r.out.String(), "DATA RACE") {
		r.t.Errorf("the relay reported a data race:\n%s", r.out)
	}
	return r.code
}

func (r *relay) webhooks() []webhooks.Webhook {
	return readJSONL[webhooks.Webhook](r.t, filepath.Join(r.dataDir, webhooks.WebhooksFile))
}

func (r *relay) deliveries() []webhooks.Delivery {
	return readJSONL[webhooks.Delivery](r.t, filepath.Join(r.dataDir, webhooks.DeliveriesFile))
}

func startSink(t *testing.T, opts sink.Options) *sink.Sink {
	t.Helper()
	s, err := sink.Start(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestE2EStoresForwardsRetriesAndLists(t *testing.T) {
	flaky := startSink(t, sink.Options{FailFirst: 2})
	healthy := startSink(t, sink.Options{})
	down := startSink(t, sink.Options{Status: 503})
	dataDir := filepath.Join(t.TempDir(), "data")
	r := startRelay(t, dataDir, []string{flaky.URL(), healthy.URL(), down.URL()}, e2eToken)

	body := []byte(`{"event":"invoice.paid","amount":4200}`)
	status, answer := request(t, "POST", r.base+"/stripe/events?source=test", body, map[string]string{
		"Content-Type":     "application/json",
		"Authorization":    "Bearer sender-secret",
		"Stripe-Signature": "t=1,v1=abc",
	})
	if status != 202 {
		t.Fatalf("POST = %d %s", status, answer)
	}
	var accepted webhooks.Accepted
	if err := json.Unmarshal(answer, &accepted); err != nil {
		t.Fatal(err)
	}
	wid := accepted.ID
	if !accepted.Stored || accepted.ForwardingTo != 3 {
		t.Errorf("accepted = %+v", accepted)
	}

	// The webhook is on disk before forwarding finishes, with secrets redacted.
	stored := r.webhooks()
	if len(stored) != 1 {
		t.Fatalf("stored %d webhooks, want 1", len(stored))
	}
	w := stored[0]
	if w.ID != wid || w.Path != "/stripe/events" || w.Query != "source=test" || w.Body != string(body) {
		t.Errorf("stored = %+v", w)
	}
	if !regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z$`).MatchString(w.ReceivedAt) {
		t.Errorf("received_at = %q", w.ReceivedAt)
	}
	storedHeaders := map[string]string{}
	for _, h := range w.Headers {
		storedHeaders[strings.ToLower(h.Name)] = h.Value
	}
	if storedHeaders["authorization"] != "[redacted]" || storedHeaders["stripe-signature"] != "[redacted]" || storedHeaders["content-type"] != "application/json" {
		t.Errorf("stored headers = %v", storedHeaders)
	}
	raw, _ := os.ReadFile(filepath.Join(dataDir, webhooks.WebhooksFile))
	if bytes.Contains(raw, []byte("sender-secret")) {
		t.Error("webhooks.jsonl contains the sender's credential")
	}

	waitFor(t, "3 deliveries", func() bool { return len(r.deliveries()) == 3 })
	byDest := map[string]webhooks.Delivery{}
	for _, d := range r.deliveries() {
		byDest[d.Destination] = d
	}
	if d := byDest[flaky.URL()]; !d.OK || d.Attempts != 3 {
		t.Errorf("flaky delivery = %+v, want ok after 3 attempts", d)
	}
	if d := byDest[healthy.URL()]; !d.OK || d.Attempts != 1 {
		t.Errorf("healthy delivery = %+v, want ok after 1 attempt", d)
	}
	if d := byDest[down.URL()]; d.OK || d.Attempts != 4 || d.Status != 503 {
		t.Errorf("down delivery = %+v, want failed 503 after 4 attempts", d)
	}

	if n := len(flaky.Requests()); n != 3 {
		t.Errorf("flaky got %d requests, want 3", n)
	}
	if n := len(down.Requests()); n != 4 {
		t.Errorf("down got %d requests, want 4", n)
	}
	reqs := healthy.Requests()
	if len(reqs) != 1 {
		t.Fatalf("healthy got %d requests, want 1", len(reqs))
	}
	got := reqs[0]
	if !bytes.Equal(got.Body, body) || got.Path != "/in" {
		t.Errorf("healthy got %s %q", got.Path, got.Body)
	}
	for name, want := range map[string]string{
		"Content-Type":         "application/json",
		"Stripe-Signature":     "t=1,v1=abc",
		"Authorization":        "Bearer sender-secret",
		"X-Webhook-Relay-Id":   wid,
		"X-Webhook-Relay-Path": "/stripe/events",
	} {
		if v := got.Header.Get(name); v != want {
			t.Errorf("forwarded %s = %q, want %q", name, v, want)
		}
	}

	out := r.out.String()
	for _, line := range []string{
		fmt.Sprintf("received POST /stripe/events (%d bytes) as %s\n", len(body), wid),
		fmt.Sprintf("forwarded %s -> %s: ok 200 after 3 attempts\n", wid, flaky.URL()),
		fmt.Sprintf("forwarded %s -> %s: ok 200 after 1 attempt\n", wid, healthy.URL()),
		fmt.Sprintf("forwarded %s -> %s: FAILED after 4 attempts (destination answered 503)\n", wid, down.URL()),
	} {
		if !strings.Contains(out, line) {
			t.Errorf("output lacks %q:\n%s", line, out)
		}
	}

	if s, _ := request(t, "GET", r.base+"/webhooks", nil, nil); s != 401 {
		t.Errorf("list without token = %d, want 401", s)
	}
	if s, _ := request(t, "GET", r.base+"/webhooks", nil, map[string]string{"Authorization": "Bearer nope"}); s != 401 {
		t.Errorf("list with wrong token = %d, want 401", s)
	}
	status, listed := request(t, "GET", r.base+"/webhooks", nil, map[string]string{"Authorization": "Bearer " + e2eToken})
	if status != 200 {
		t.Fatalf("list = %d", status)
	}
	var listing webhooks.Listing
	if err := json.Unmarshal(listed, &listing); err != nil {
		t.Fatal(err)
	}
	if listing.Total != 1 || listing.Webhooks[0].Webhook.ID != wid || len(listing.Webhooks[0].Deliveries) != 3 {
		t.Errorf("listing = %+v", listing)
	}
}

func TestE2EBinaryBodyRoundTrips(t *testing.T) {
	healthy := startSink(t, sink.Options{})
	r := startRelay(t, filepath.Join(t.TempDir(), "data"), []string{healthy.URL()}, e2eToken)
	body := make([]byte, 256)
	for i := range body {
		body[i] = byte(i)
	}
	if s, _ := request(t, "POST", r.base+"/bin", body, map[string]string{"Content-Type": "application/octet-stream"}); s != 202 {
		t.Fatalf("POST = %d", s)
	}
	waitFor(t, "the forward", func() bool { return len(healthy.Requests()) == 1 })
	if got := healthy.Requests()[0].Body; !bytes.Equal(got, body) {
		t.Errorf("destination got %x", got)
	}
	w := r.webhooks()[0]
	decoded, _ := base64.StdEncoding.DecodeString(w.Body)
	if w.BodyEncoding != "base64" || !bytes.Equal(decoded, body) || w.BodyBytes != 256 {
		t.Errorf("stored %+v", w)
	}
}

func TestE2ERestartKeepsHistoryAndContinuesIDs(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	first := startRelay(t, dataDir, nil, "")
	if s, _ := request(t, "POST", first.base+"/a", []byte("1"), nil); s != 202 {
		t.Fatalf("POST /a = %d", s)
	}
	if code := first.stop(syscall.SIGINT); code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	out := first.out.String()
	for _, want := range []string{"stopped\n", "webhooks are stored only", "warning: no token set"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}

	again := startRelay(t, dataDir, nil, "")
	status, answer := request(t, "POST", again.base+"/b", []byte("2"), nil)
	var accepted webhooks.Accepted
	json.Unmarshal(answer, &accepted)
	if status != 202 || !strings.HasSuffix(accepted.ID, "_2") {
		t.Fatalf("POST /b = %d %s, want an ID ending in _2", status, answer)
	}
	status, listed := request(t, "GET", again.base+"/webhooks?limit=10", nil, nil)
	var listing webhooks.Listing
	json.Unmarshal(listed, &listing)
	if status != 200 || listing.Total != 2 || listing.Webhooks[0].Webhook.Path != "/b" || listing.Webhooks[1].Webhook.Path != "/a" {
		t.Fatalf("listing = %d %s", status, listed)
	}
}

func TestE2EStopForwardsWhatIsStillQueued(t *testing.T) {
	flaky := startSink(t, sink.Options{FailFirst: 2})
	r := startRelay(t, filepath.Join(t.TempDir(), "data"), []string{flaky.URL()}, e2eToken)
	if s, _ := request(t, "POST", r.base+"/late", []byte("{}"), nil); s != 202 {
		t.Fatalf("POST = %d", s)
	}
	// SIGTERM arrives while the first retry wait is still running.
	if code := r.stop(syscall.SIGTERM); code != 0 {
		t.Fatalf("exit code = %d, want 0\n%s", code, r.out)
	}
	ds := r.deliveries()
	if len(ds) != 1 || !ds[0].OK || ds[0].Attempts != 3 {
		t.Fatalf("deliveries = %+v, want one ok after 3 attempts", ds)
	}
	if !strings.HasSuffix(r.out.String(), "stopped\n") {
		t.Errorf("output does not end with stopped:\n%s", r.out)
	}
}

func TestE2ERefusesOversizedBodiesAndReservedPaths(t *testing.T) {
	r := startRelay(t, filepath.Join(t.TempDir(), "data"), nil, "")
	status, answer := request(t, "POST", r.base+"/big", bytes.Repeat([]byte("x"), webhooks.MaxBodyBytes+1), nil)
	if status != 413 || string(answer) != "Content Too Large\n" {
		t.Errorf("oversized body = %d %q", status, answer)
	}
	if s, _ := request(t, "POST", r.base+"/webhooks", []byte("x"), nil); s != 405 {
		t.Errorf("POST /webhooks = %d, want 405", s)
	}
	if s, _ := request(t, "GET", r.base+"/anything", nil, nil); s != 405 {
		t.Errorf("GET /anything = %d, want 405", s)
	}
	if n := len(r.webhooks()); n != 0 {
		t.Errorf("stored %d webhooks from refused requests", n)
	}
}

func TestE2EExitCodes(t *testing.T) {
	busy, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	busyPort := fmt.Sprint(busy.Addr().(*net.TCPAddr).Port)
	dataDir := filepath.Join(t.TempDir(), "data")
	notADir := filepath.Join(t.TempDir(), "file")
	os.WriteFile(notADir, nil, 0o600)

	cases := []struct {
		args   []string
		code   int
		stderr string
	}{
		{[]string{"--to", "ftp://x.test", "--data-dir", dataDir}, 2, "destination must start with http:// or https://"},
		{[]string{"--bogus"}, 2, "flag provided but not defined"},
		{[]string{"--token", "", "--data-dir", dataDir}, 2, "--token / RELAY_TOKEN is set but empty"},
		{[]string{"--port", busyPort, "--data-dir", dataDir}, 1, "could not listen on 127.0.0.1:" + busyPort},
		{[]string{"--data-dir", filepath.Join(notADir, "sub")}, 1, "could not create data directory"},
		{[]string{"--version"}, 0, ""},
	}
	for _, c := range cases {
		cmd := exec.Command(binary, c.args...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		cmd.Run()
		if code := cmd.ProcessState.ExitCode(); code != c.code {
			t.Errorf("%v: exit %d, want %d (%s)", c.args, code, c.code, stderr.String())
		}
		if !strings.Contains(stderr.String(), c.stderr) {
			t.Errorf("%v: stderr = %q, want it to contain %q", c.args, stderr.String(), c.stderr)
		}
	}
}
