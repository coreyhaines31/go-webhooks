package webhooks

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testApp struct {
	*App
	jobs chan Job
	out  *bytes.Buffer
}

func newApp(t *testing.T, token string, destinations, queue int, firstSeq uint64) *testApp {
	t.Helper()
	ta := &testApp{jobs: make(chan Job, queue), out: &bytes.Buffer{}}
	ta.App = &App{
		Store:        &Store{Dir: t.TempDir()},
		Log:          &Logger{W: ta.out},
		Token:        token,
		Destinations: destinations,
		Jobs:         ta.jobs,
		NextSeq:      firstSeq,
		Now:          func() time.Time { return time.Unix(0, 0) },
	}
	return ta
}

// call sends one request to the app. headers holds "Name: value" lines.
func (a *testApp) call(method, target, body string, headers ...string) *http.Response {
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, r)
	for _, h := range headers {
		name, value, _ := strings.Cut(h, ":")
		req.Header.Add(strings.TrimSpace(name), strings.TrimSpace(value))
	}
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, req)
	return rec.Result()
}

func bodyText(t *testing.T, r *http.Response) string {
	t.Helper()
	b, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestAPostedWebhookIsStoredQueuedForForwardingAndAnswered202(t *testing.T) {
	a := newApp(t, "", 2, 4, 7)
	a.Now = func() time.Time { return time.UnixMilli(1_798_317_408_968) }
	r := a.call("POST", "/github/push?delivery=9", `{"ref":"main"}`,
		"Content-Type: application/json",
		"Authorization: Bearer sender",
		"X-Hub-Signature-256: sha256=f00",
	)
	if r.StatusCode != 202 {
		t.Fatalf("status = %d, want 202", r.StatusCode)
	}
	if got := bodyText(t, r); got != `{"id":"wh_1798317408968_7","stored":true,"forwarding_to":2}` {
		t.Errorf("body = %s", got)
	}
	if ct := r.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}

	stored, err := a.Store.Webhooks()
	if err != nil || len(stored) != 1 {
		t.Fatalf("stored %d webhooks (%v), want 1", len(stored), err)
	}
	w := stored[0]
	if w.ID != "wh_1798317408968_7" || w.ReceivedAt != "2026-12-26T20:36:48.968Z" {
		t.Errorf("id/time = %s %s", w.ID, w.ReceivedAt)
	}
	if w.Path != "/github/push" || w.Query != "delivery=9" {
		t.Errorf("path/query = %s ? %s", w.Path, w.Query)
	}
	if w.Body != `{"ref":"main"}` || w.BodyEncoding != "utf8" || w.BodyBytes != 14 {
		t.Errorf("body = %q (%s, %d bytes)", w.Body, w.BodyEncoding, w.BodyBytes)
	}
	for name, want := range map[string]string{
		"host":                "example.com",
		"content-type":        "application/json",
		"authorization":       Redacted,
		"x-hub-signature-256": Redacted,
	} {
		if got, _ := findHeader(w.Headers, name); got != want {
			t.Errorf("stored %s = %q, want %q", name, got, want)
		}
	}

	if len(a.jobs) != 1 {
		t.Fatalf("queued %d jobs, want 1", len(a.jobs))
	}
	job := <-a.jobs
	if job.ID != w.ID || job.Path != "/github/push" || string(job.Body) != `{"ref":"main"}` {
		t.Errorf("job = %+v", job)
	}
	if v, _ := findHeader(job.Headers, "authorization"); v != "Bearer sender" {
		t.Errorf("job authorization = %q, want the original value", v)
	}
	if v, _ := findHeader(job.Headers, "x-hub-signature-256"); v != "sha256=f00" {
		t.Errorf("job signature = %q, want the original value", v)
	}
	if _, ok := findHeader(job.Headers, "host"); ok {
		t.Error("job carries Host")
	}

	if !strings.Contains(a.out.String(), "received POST /github/push (14 bytes) as wh_1798317408968_7\n") {
		t.Errorf("log = %q", a.out)
	}
}

func TestTheRootPathAlsoReceivesAndIDsCountUp(t *testing.T) {
	a := newApp(t, "", 1, 4, 1)
	if s := a.call("POST", "/", "a").StatusCode; s != 202 {
		t.Fatalf("POST / = %d", s)
	}
	if s := a.call("POST", "/x/y/z", "b").StatusCode; s != 202 {
		t.Fatalf("POST /x/y/z = %d", s)
	}
	stored, _ := a.Store.Webhooks()
	if len(stored) != 2 || stored[0].ID != "wh_0_1" || stored[0].Path != "/" || stored[1].ID != "wh_0_2" || stored[1].Path != "/x/y/z" {
		t.Fatalf("stored = %+v", stored)
	}
	if len(a.jobs) != 2 {
		t.Errorf("queued %d jobs, want 2", len(a.jobs))
	}
}

func TestThePathIsStoredAsSentWithoutDecoding(t *testing.T) {
	a := newApp(t, "", 0, 1, 1)
	a.call("POST", "/a%2Fb/c%20d?x=%26", "{}")
	stored, _ := a.Store.Webhooks()
	if stored[0].Path != "/a%2Fb/c%20d" || stored[0].Query != "x=%26" {
		t.Errorf("path/query = %q ? %q", stored[0].Path, stored[0].Query)
	}
}

func TestWithNoDestinationsAWebhookIsStoredButNotQueued(t *testing.T) {
	a := newApp(t, "", 0, 4, 1)
	r := a.call("POST", "/hook", "{}")
	if r.StatusCode != 202 || !strings.Contains(bodyText(t, r), `"forwarding_to":0`) {
		t.Fatalf("answer = %d", r.StatusCode)
	}
	if n, _ := a.Store.CountWebhooks(); n != 1 {
		t.Errorf("stored %d, want 1", n)
	}
	if len(a.jobs) != 0 {
		t.Errorf("queued %d jobs, want 0", len(a.jobs))
	}
}

func TestAFullForwardQueueAnswers503AfterStoringTheWebhook(t *testing.T) {
	a := newApp(t, "", 1, 1, 1)
	if s := a.call("POST", "/a", "1").StatusCode; s != 202 {
		t.Fatalf("first = %d", s)
	}
	r := a.call("POST", "/a", "2")
	if r.StatusCode != 503 {
		t.Fatalf("second = %d, want 503", r.StatusCode)
	}
	if got := bodyText(t, r); got != `{"code":"busy","message":"stored, but the forward queue is full; retry later"}` {
		t.Errorf("body = %s", got)
	}
	if n, _ := a.Store.CountWebhooks(); n != 2 {
		t.Errorf("stored %d, want 2", n)
	}
	if len(a.jobs) != 1 {
		t.Errorf("queued %d jobs, want 1", len(a.jobs))
	}
	if !strings.Contains(a.out.String(), "error: forward queue is full; stored wh_0_2 but did not queue it") {
		t.Errorf("log = %q", a.out)
	}
}

func TestABodyOver1MiBIsRefusedAndNotStored(t *testing.T) {
	a := newApp(t, "", 1, 4, 1)
	big := strings.Repeat("x", MaxBodyBytes+1)
	r := a.call("POST", "/big", big)
	if r.StatusCode != 413 || bodyText(t, r) != "Content Too Large\n" {
		t.Fatalf("answer = %d", r.StatusCode)
	}

	// Without a Content-Length the limit applies while reading.
	req := httptest.NewRequest("POST", "/big", io.MultiReader(strings.NewReader(big)))
	req.ContentLength = -1
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, req)
	if rec.Code != 413 {
		t.Fatalf("chunked answer = %d", rec.Code)
	}

	if s := a.call("POST", "/max", strings.Repeat("x", MaxBodyBytes)).StatusCode; s != 202 {
		t.Fatalf("exactly 1 MiB = %d, want 202", s)
	}
	stored, _ := a.Store.Webhooks()
	if len(stored) != 1 || stored[0].Path != "/max" {
		t.Fatalf("stored %d webhooks, want only /max", len(stored))
	}
}

func TestAStoreFailureAnswers500(t *testing.T) {
	a := newApp(t, "", 1, 4, 1)
	a.Store.Dir = filepath.Join(a.Store.Dir, "missing")
	r := a.call("POST", "/a", "1")
	if r.StatusCode != 500 || bodyText(t, r) != `{"code":"store","message":"could not store the webhook"}` {
		t.Fatalf("answer = %d", r.StatusCode)
	}
	if len(a.jobs) != 0 {
		t.Error("a webhook that was not stored was queued")
	}
	if !strings.Contains(a.out.String(), "error: could not store webhook wh_0_1") {
		t.Errorf("log = %q", a.out)
	}

	b := newApp(t, "", 0, 1, 1)
	os.Mkdir(filepath.Join(b.Store.Dir, WebhooksFile), 0o700)
	if s := b.call("GET", "/webhooks", "").StatusCode; s != 500 {
		t.Errorf("list with an unreadable store = %d, want 500", s)
	}
}

func TestListingNeedsTheBearerTokenWhenOneIsSet(t *testing.T) {
	a := newApp(t, "s3cret", 0, 4, 1)
	a.call("POST", "/one", "1")
	a.call("POST", "/two", "2")

	missing := a.call("GET", "/webhooks", "")
	if missing.StatusCode != 401 || missing.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("no token = %d, WWW-Authenticate %q", missing.StatusCode, missing.Header.Get("WWW-Authenticate"))
	}
	if got := bodyText(t, missing); got != `{"code":"unauthorized","message":"send Authorization: Bearer <token>"}` {
		t.Errorf("401 body = %s", got)
	}
	for _, auth := range []string{
		"Authorization: Bearer wrong",
		"Authorization: Bearer s3cret-but-longer",
		"Authorization: Bearer s3cre",
		"Authorization: Basic s3cret",
		"Authorization: Bearer",
		"Authorization: Bearers3cret",
	} {
		if s := a.call("GET", "/webhooks", "", auth).StatusCode; s != 401 {
			t.Errorf("%q = %d, want 401", auth, s)
		}
	}

	ok := a.call("GET", "/webhooks?limit=1", "", "Authorization: bearer  s3cret")
	if ok.StatusCode != 200 {
		t.Fatalf("right token = %d", ok.StatusCode)
	}
	var l Listing
	if err := json.Unmarshal([]byte(bodyText(t, ok)), &l); err != nil {
		t.Fatal(err)
	}
	if l.Total != 2 || len(l.Webhooks) != 1 || l.Webhooks[0].Webhook.Path != "/two" {
		t.Fatalf("listing = %+v", l)
	}
}

func TestListingIsOpenWhenNoTokenIsSet(t *testing.T) {
	a := newApp(t, "", 0, 4, 1)
	r := a.call("GET", "/webhooks", "")
	if r.StatusCode != 200 || bodyText(t, r) != `{"total":0,"webhooks":[]}` {
		t.Fatalf("GET /webhooks = %d", r.StatusCode)
	}
	health := a.call("GET", "/healthz", "")
	if health.StatusCode != 200 || bodyText(t, health) != "ok\n" {
		t.Fatalf("GET /healthz = %d", health.StatusCode)
	}
}

func TestOtherMethodsAndReservedPathsAnswer405(t *testing.T) {
	a := newApp(t, "", 1, 4, 1)
	cases := []struct{ method, target, allow string }{
		{"PUT", "/hook", "POST"},
		{"GET", "/hook", "POST"},
		{"DELETE", "/", "POST"},
		{"POST", "/webhooks", "GET"},
		{"POST", "/healthz", "GET"},
		{"DELETE", "/webhooks", "GET"},
	}
	for _, c := range cases {
		r := a.call(c.method, c.target, "x")
		if r.StatusCode != 405 || r.Header.Get("Allow") != c.allow || bodyText(t, r) != "Method Not Allowed\n" {
			t.Errorf("%s %s = %d Allow %q, want 405 Allow %q", c.method, c.target, r.StatusCode, r.Header.Get("Allow"), c.allow)
		}
	}
	if n, _ := a.Store.CountWebhooks(); n != 0 {
		t.Errorf("stored %d webhooks from refused requests", n)
	}
}

func TestTheListLimitDefaultsClampsAndIgnoresJunk(t *testing.T) {
	cases := map[string]int{
		"":                           DefaultListLimit,
		"limit=5":                    5,
		"a=1&limit=7":                7,
		"limit=0":                    1,
		"limit=100000":               MaxListLimit,
		"limit=lots":                 DefaultListLimit,
		"limit=-3":                   DefaultListLimit,
		"limit=":                     DefaultListLimit,
		"limited=3":                  DefaultListLimit,
		"limit=99999999999999999999": DefaultListLimit,
	}
	for query, want := range cases {
		if got := ListLimit(query); got != want {
			t.Errorf("ListLimit(%q) = %d, want %d", query, got, want)
		}
	}
}
