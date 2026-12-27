package webhooks

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// destination is a local test server that answers each request with the next status from
// a script, repeating the last one, and records what it received.
type destination struct {
	*httptest.Server
	mu       sync.Mutex
	statuses []int
	got      []*http.Request
	bodies   [][]byte
}

func newDestination(t *testing.T, statuses ...int) *destination {
	t.Helper()
	d := &destination{statuses: statuses}
	d.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		d.mu.Lock()
		d.got = append(d.got, r)
		d.bodies = append(d.bodies, body)
		status := d.statuses[min(len(d.got), len(d.statuses))-1]
		d.mu.Unlock()
		if status >= 300 && status < 400 {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(d.Close)
	return d
}

func (d *destination) requests() []*http.Request {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*http.Request(nil), d.got...)
}

// testForwarder records the sleeps it was asked for instead of sleeping.
type testForwarder struct {
	*Forwarder
	out    *bytes.Buffer
	sleeps []time.Duration
}

func newForwarder(t *testing.T) *testForwarder {
	t.Helper()
	tf := &testForwarder{out: &bytes.Buffer{}}
	tf.Forwarder = &Forwarder{
		Client: NewClient(AttemptTimeout),
		Store:  &Store{Dir: t.TempDir()},
		Log:    &Logger{W: tf.out},
		Now:    func() time.Time { return time.UnixMilli(1_798_317_409_000) },
		Sleep:  func(d time.Duration) { tf.sleeps = append(tf.sleeps, d) },
	}
	return tf
}

func jobOf(body string) Job {
	return Job{
		ID:   "wh_1_1",
		Path: "/stripe",
		Headers: []Header{
			{"Content-Type", "application/json"},
			{"X-Hub-Signature-256", "sha256=f00"},
		},
		Body: []byte(body),
	}
}

func TestADestinationThatAnswers2xxGetsOneAttemptCarryingTheWebhook(t *testing.T) {
	dest := newDestination(t, 204)
	f := newForwarder(t)
	url := dest.URL + "/ok?x=1"
	d := f.Forward(url, jobOf(`{"a":1}`))
	want := Delivery{WebhookID: "wh_1_1", Destination: url, OK: true, Status: 204, Attempts: 1, FinishedAt: "2026-12-26T20:36:49Z"}
	if d != want {
		t.Fatalf("delivery = %+v, want %+v", d, want)
	}
	if len(f.sleeps) != 0 {
		t.Errorf("slept %v after a success", f.sleeps)
	}
	reqs := dest.requests()
	if len(reqs) != 1 {
		t.Fatalf("destination got %d requests, want 1", len(reqs))
	}
	r := reqs[0]
	if r.Method != "POST" || r.URL.Path != "/ok" || r.URL.RawQuery != "x=1" {
		t.Errorf("request = %s %s, want POST /ok?x=1", r.Method, r.URL)
	}
	for name, want := range map[string]string{
		"Content-Type":         "application/json",
		"X-Hub-Signature-256":  "sha256=f00",
		"X-Webhook-Relay-Id":   "wh_1_1",
		"X-Webhook-Relay-Path": "/stripe",
		"Accept-Encoding":      "",
	} {
		if got := r.Header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if string(dest.bodies[0]) != `{"a":1}` {
		t.Errorf("body = %q", dest.bodies[0])
	}
}

func TestAHeaderThatIsNotValidToSendIsLeftOutAndTheRestStillGo(t *testing.T) {
	dest := newDestination(t, 200)
	f := newForwarder(t)
	job := jobOf("{}")
	job.Headers = append(job.Headers, Header{"X-Bad", "a\x01b"}, Header{"X-Good", "yes"})
	if d := f.Forward(dest.URL+"/ok", job); !d.OK {
		t.Fatalf("delivery failed: %+v", d)
	}
	r := dest.requests()[0]
	if _, ok := r.Header["X-Bad"]; ok {
		t.Error("X-Bad was forwarded")
	}
	if r.Header.Get("X-Good") != "yes" {
		t.Error("X-Good was not forwarded")
	}
}

func TestADestinationThatKeepsFailingGetsFourAttempts500msApart(t *testing.T) {
	dest := newDestination(t, 503)
	f := newForwarder(t)
	d := f.Forward(dest.URL+"/down", jobOf("{}"))
	if d.OK || d.Status != 503 || d.Attempts != MaxAttempts || d.Error != "destination answered 503" {
		t.Fatalf("delivery = %+v", d)
	}
	if n := len(dest.requests()); n != 4 {
		t.Errorf("destination got %d requests, want 4", n)
	}
	want := []time.Duration{500 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond}
	if !reflect.DeepEqual(f.sleeps, want) {
		t.Errorf("sleeps = %v, want three waits of 500ms between four attempts", f.sleeps)
	}
}

func TestADestinationThatRecoversIsRecordedWithItsAttemptCount(t *testing.T) {
	dest := newDestination(t, 500, 502, 200)
	f := newForwarder(t)
	d := f.Forward(dest.URL, jobOf("{}"))
	if !d.OK || d.Status != 200 || d.Attempts != 3 || d.Error != "" {
		t.Fatalf("delivery = %+v, want ok 200 after 3 attempts", d)
	}
	if len(f.sleeps) != 2 {
		t.Errorf("slept %d times, want 2", len(f.sleeps))
	}
}

func TestAConnectionFailureIsRetried(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	f := newForwarder(t)
	d := f.Forward("http://"+addr+"/gone", jobOf("{}"))
	if d.OK || d.Status != 0 || d.Attempts != 4 || !strings.Contains(d.Error, "connection refused") {
		t.Fatalf("delivery = %+v, want 4 failed attempts with connection refused", d)
	}
}

func TestATimeoutIsRetried(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(slow.Close)
	t.Cleanup(func() { close(release) })
	f := newForwarder(t)
	f.Client = NewClient(50 * time.Millisecond)
	d := f.Forward(slow.URL, jobOf("{}"))
	if d.OK || d.Status != 0 || d.Attempts != 4 || !strings.Contains(d.Error, "Timeout") {
		t.Fatalf("delivery = %+v, want 4 timed-out attempts", d)
	}
}

func TestA4xxOtherThan408425And429IsNotRetried(t *testing.T) {
	f := newForwarder(t)
	for _, status := range []int{400, 401, 404, 422} {
		dest := newDestination(t, status)
		if d := f.Forward(dest.URL, jobOf("{}")); d.OK || d.Status != status || d.Attempts != 1 {
			t.Errorf("%d: delivery = %+v, want 1 failed attempt", status, d)
		}
	}
	if len(f.sleeps) != 0 {
		t.Errorf("slept %v for answers that are not retried", f.sleeps)
	}
	for _, status := range []int{408, 425, 429} {
		dest := newDestination(t, status)
		if d := f.Forward(dest.URL, jobOf("{}")); d.OK || d.Status != status || d.Attempts != 4 {
			t.Errorf("%d: delivery = %+v, want 4 failed attempts", status, d)
		}
	}
}

func TestARedirectIsRecordedAsTheAnswerAndNotFollowed(t *testing.T) {
	dest := newDestination(t, 302)
	f := newForwarder(t)
	d := f.Forward(dest.URL+"/moved", jobOf("{}"))
	if d.OK || d.Status != 302 || d.Attempts != 1 || d.Error != "destination answered 302" {
		t.Fatalf("delivery = %+v, want one failed attempt answered 302", d)
	}
	if n := len(dest.requests()); n != 1 {
		t.Errorf("destination got %d requests, want 1 (redirect followed?)", n)
	}
}

func TestAnUnusableDestinationURLIsNotRetried(t *testing.T) {
	f := newForwarder(t)
	d := f.Forward("http://bad host/", jobOf("{}"))
	if d.OK || d.Attempts != 1 || !strings.HasPrefix(d.Error, "could not build the request: ") {
		t.Fatalf("delivery = %+v", d)
	}
}

func TestDeliverForwardsToEveryDestinationThenPrintsAndStoresEachOutcome(t *testing.T) {
	one := newDestination(t, 200)
	two := newDestination(t, 400)
	f := newForwarder(t)
	a, b := one.URL+"/a", two.URL+"/b"
	ds := f.Deliver([]string{a, b}, jobOf("{}"))
	if len(ds) != 2 || !ds[0].OK || ds[1].OK {
		t.Fatalf("deliveries = %+v", ds)
	}
	stored, err := f.Store.Deliveries()
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 2 || stored[0].Destination != a || stored[1].Status != 400 {
		t.Fatalf("stored = %+v", stored)
	}
	want := "forwarded wh_1_1 -> " + a + ": ok 200 after 1 attempt\n" +
		"forwarded wh_1_1 -> " + b + ": FAILED after 1 attempt (destination answered 400)\n"
	if f.out.String() != want {
		t.Errorf("log =\n%s\nwant\n%s", f.out, want)
	}
}

func TestRunForwardsQueuedJobsUntilTheQueueCloses(t *testing.T) {
	dest := newDestination(t, 200)
	f := newForwarder(t)
	jobs := make(chan Job, 3)
	for _, id := range []string{"wh_1", "wh_2", "wh_3"} {
		j := jobOf("{}")
		j.ID = id
		jobs <- j
	}
	close(jobs)
	f.Run(jobs, []string{dest.URL})
	reqs := dest.requests()
	if len(reqs) != 3 || reqs[2].Header.Get("X-Webhook-Relay-Id") != "wh_3" {
		t.Fatalf("destination got %d requests, want wh_1..wh_3 in order", len(reqs))
	}
}

func TestDescribeDelivery(t *testing.T) {
	ok := Delivery{WebhookID: "wh_1", Destination: "http://d.test", OK: true, Status: 200, Attempts: 3}
	if got := DescribeDelivery(ok); got != "forwarded wh_1 -> http://d.test: ok 200 after 3 attempts" {
		t.Errorf("got %q", got)
	}
	failed := Delivery{WebhookID: "wh_1", Destination: "http://d.test", Status: 503, Attempts: 4, Error: "destination answered 503"}
	if got := DescribeDelivery(failed); got != "forwarded wh_1 -> http://d.test: FAILED after 4 attempts (destination answered 503)" {
		t.Errorf("got %q", got)
	}
}
