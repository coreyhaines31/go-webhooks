package webhooks

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// Retry settings for forwarding.
const (
	// MaxAttempts is the attempts per destination: the first try plus three retries.
	MaxAttempts = 4
	// RetryDelay is the wait between attempts to one destination.
	RetryDelay = 500 * time.Millisecond
	// AttemptTimeout limits one attempt, from connecting to reading the whole response.
	AttemptTimeout = 5 * time.Second
	// maxResponseBytes is the most response body the relay reads; it only needs the status.
	maxResponseBytes = 64 * 1024
)

// Job is a received webhook waiting to be forwarded.
type Job struct {
	ID   string
	Path string
	// Headers to pass on, already stripped of hop-by-hop headers.
	Headers []Header
	Body    []byte
}

// Logger prints one line at a time to W, so lines from concurrent goroutines never mix.
type Logger struct {
	mu sync.Mutex
	W  io.Writer
}

// Say prints line followed by a newline. Write errors, such as a closed pipe, are ignored.
func (l *Logger) Say(line string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	io.WriteString(l.W, line+"\n")
}

// NewClient returns the HTTP client used for forwarding. Each request may take at most
// timeout. It does not follow redirects, so a 3xx is recorded as the destination's answer;
// it does not use a proxy, so destinations are used exactly as given; and it does not ask
// for compressed responses, so destinations see only the sender's headers and the relay's.
func NewClient(timeout time.Duration) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.DisableCompression = true
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// Forwarder sends jobs to destinations and records the outcomes.
type Forwarder struct {
	Client *http.Client
	Store  *Store
	Log    *Logger
	// Now and Sleep default to time.Now and time.Sleep; tests replace them.
	Now   func() time.Time
	Sleep func(time.Duration)
}

// attemptResult is the outcome of one attempt.
type attemptResult struct {
	status int
	err    string
	ok     bool
	retry  bool
}

// buildRequest builds the request for one attempt. A received header that is not valid to
// send, such as one with a control byte in its value, is left out.
func buildRequest(dest string, job Job) (*http.Request, error) {
	req, err := http.NewRequest(http.MethodPost, dest, bytes.NewReader(job.Body))
	if err != nil {
		return nil, err
	}
	for _, h := range job.Headers {
		if validHeader(h.Name, h.Value) {
			req.Header.Add(h.Name, h.Value)
		}
	}
	req.Header.Set("X-Webhook-Relay-Id", job.ID)
	req.Header.Set("X-Webhook-Relay-Path", job.Path)
	return req, nil
}

// retryableStatus reports whether a destination is likely to answer differently later.
func retryableStatus(status int) bool {
	switch status {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	}
	return status >= 500 && status <= 599
}

func (f *Forwarder) attemptOnce(dest string, job Job) attemptResult {
	req, err := buildRequest(dest, job)
	if err != nil {
		return attemptResult{err: "could not build the request: " + err.Error()}
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		return attemptResult{err: err.Error(), retry: true}
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		return attemptResult{status: resp.StatusCode, ok: true}
	}
	return attemptResult{
		status: resp.StatusCode,
		err:    fmt.Sprintf("destination answered %d", resp.StatusCode),
		retry:  retryableStatus(resp.StatusCode),
	}
}

func (f *Forwarder) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

func (f *Forwarder) sleep(d time.Duration) {
	if f.Sleep != nil {
		f.Sleep(d)
		return
	}
	time.Sleep(d)
}

// Forward sends job to dest, making up to MaxAttempts attempts with RetryDelay between them.
// A connection error, a timeout, or a 408, 425, 429 or 5xx answer is retried; any other
// answer ends the delivery.
func (f *Forwarder) Forward(dest string, job Job) Delivery {
	for attempt := 1; ; attempt++ {
		r := f.attemptOnce(dest, job)
		if r.ok || !r.retry || attempt >= MaxAttempts {
			return Delivery{
				WebhookID:   job.ID,
				Destination: dest,
				OK:          r.ok,
				Status:      r.status,
				Attempts:    attempt,
				Error:       r.err,
				FinishedAt:  Timestamp(f.now()),
			}
		}
		f.sleep(RetryDelay)
	}
}

// DescribeDelivery returns the log line for a finished delivery.
func DescribeDelivery(d Delivery) string {
	tries := "1 attempt"
	if d.Attempts != 1 {
		tries = fmt.Sprintf("%d attempts", d.Attempts)
	}
	if d.OK {
		return fmt.Sprintf("forwarded %s -> %s: ok %d after %s", d.WebhookID, d.Destination, d.Status, tries)
	}
	return fmt.Sprintf("forwarded %s -> %s: FAILED after %s (%s)", d.WebhookID, d.Destination, tries, d.Error)
}

// Deliver forwards job to every destination in order, printing and storing each outcome. It
// returns the deliveries in destination order.
func (f *Forwarder) Deliver(destinations []string, job Job) []Delivery {
	out := make([]Delivery, 0, len(destinations))
	for _, dest := range destinations {
		d := f.Forward(dest, job)
		f.Log.Say(DescribeDelivery(d))
		if err := f.Store.SaveDelivery(d); err != nil {
			f.Log.Say(fmt.Sprintf("error: could not store delivery for %s: %v", d.WebhookID, err))
		}
		out = append(out, d)
	}
	return out
}

// Run forwards jobs one at a time until jobs is closed and empty.
func (f *Forwarder) Run(jobs <-chan Job, destinations []string) {
	for job := range jobs {
		f.Deliver(destinations, job)
	}
}
