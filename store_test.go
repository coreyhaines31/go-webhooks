package webhooks

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func sample(id, body string) Webhook {
	return NewWebhook(id, "2026-12-26T00:00:00Z", "/hooks/a", "", nil, []byte(body))
}

func deliveryFor(id, dest string, ok bool) Delivery {
	d := Delivery{WebhookID: id, Destination: dest, OK: ok, Status: 200, Attempts: 1, FinishedAt: "2026-12-26T00:00:01Z"}
	if !ok {
		d.Status, d.Attempts, d.Error = 503, 4, "destination answered 503"
	}
	return d
}

func newStore(t *testing.T) *Store {
	t.Helper()
	return &Store{Dir: t.TempDir()}
}

func TestAnEmptyDataDirectoryListsNothing(t *testing.T) {
	s := newStore(t)
	l, err := s.List(10)
	if err != nil {
		t.Fatal(err)
	}
	if l.Total != 0 || len(l.Webhooks) != 0 || l.Webhooks == nil {
		t.Fatalf("listing = %+v, want an empty, non-nil list", l)
	}
	if n, _ := s.CountWebhooks(); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}

func TestTheListIsNewestFirstLimitedAndCarriesEachWebhooksDeliveries(t *testing.T) {
	s := newStore(t)
	for _, w := range []Webhook{sample("wh_1", `{"n":1}`), sample("wh_2", `{"n":2}`), sample("wh_3", `{"n":3}`)} {
		if err := s.SaveWebhook(w); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []Delivery{
		deliveryFor("wh_2", "http://a.test/x", true),
		deliveryFor("wh_2", "http://b.test/y", false),
		deliveryFor("wh_3", "http://a.test/x", true),
	} {
		if err := s.SaveDelivery(d); err != nil {
			t.Fatal(err)
		}
	}

	l, err := s.List(2)
	if err != nil {
		t.Fatal(err)
	}
	if l.Total != 3 || len(l.Webhooks) != 2 {
		t.Fatalf("total %d, listed %d; want 3 and 2", l.Total, len(l.Webhooks))
	}
	first, second := l.Webhooks[0], l.Webhooks[1]
	if first.Webhook.ID != "wh_3" || len(first.Deliveries) != 1 {
		t.Errorf("first = %+v, want wh_3 with 1 delivery", first)
	}
	if second.Webhook.ID != "wh_2" || second.Webhook.Body != `{"n":2}` || len(second.Deliveries) != 2 {
		t.Errorf("second = %+v, want wh_2 with 2 deliveries", second)
	}
	if d := second.Deliveries[1]; d.OK || d.Destination != "http://b.test/y" {
		t.Errorf("second delivery of wh_2 = %+v, want the failed one to b.test", d)
	}
	if n, _ := s.CountWebhooks(); n != 3 {
		t.Errorf("count = %d, want 3", n)
	}

	// A webhook with no deliveries yet lists them as [] rather than null.
	l, _ = s.List(500)
	if l.Webhooks[2].Webhook.ID != "wh_1" || l.Webhooks[2].Deliveries == nil {
		t.Errorf("oldest = %+v, want wh_1 with an empty delivery list", l.Webhooks[2])
	}
}

func TestABodyThatIsNotUTF8IsStoredAsBase64(t *testing.T) {
	w := NewWebhook("wh_b", "t", "/", "", nil, []byte{0xff, 0x00, 0x41})
	if w.BodyEncoding != "base64" || w.Body != "/wBB" || w.BodyBytes != 3 {
		t.Errorf("binary body stored as %+v", w)
	}
	text := sample("wh_t", "héllo")
	if text.BodyEncoding != "utf8" || text.Body != "héllo" || text.BodyBytes != 6 {
		t.Errorf("text body stored as %+v", text)
	}
}

func TestADamagedLineIsSkippedInsteadOfHidingTheRest(t *testing.T) {
	s := newStore(t)
	if err := s.SaveWebhook(sample("wh_1", "a")); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(s.Dir, WebhooksFile), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString("{\"id\":\"wh_cut\n")
	f.Close()
	if err := s.SaveWebhook(sample("wh_2", "b")); err != nil {
		t.Fatal(err)
	}
	l, err := s.List(10)
	if err != nil {
		t.Fatal(err)
	}
	if l.Total != 2 || l.Webhooks[0].Webhook.ID != "wh_2" || l.Webhooks[1].Webhook.ID != "wh_1" {
		t.Fatalf("listing = %+v, want wh_2 then wh_1", l)
	}
}

func TestStoredRecordsKeepTheTimePathQueryAndHeaders(t *testing.T) {
	s := newStore(t)
	w := NewWebhook(
		"wh_9",
		Timestamp(time.UnixMilli(1_798_317_408_968)),
		"/stripe",
		"x=1",
		[]Header{{"Content-Type", "application/json"}},
		[]byte(`{"html":"<b>&</b>"}`),
	)
	if err := s.SaveWebhook(w); err != nil {
		t.Fatal(err)
	}
	back, err := s.Webhooks()
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != 1 || !reflect.DeepEqual(back[0], w) {
		t.Fatalf("read back %+v, want %+v", back, w)
	}
	if back[0].ReceivedAt != "2026-12-26T20:36:48.968Z" {
		t.Errorf("received_at = %q", back[0].ReceivedAt)
	}
	raw, _ := os.ReadFile(filepath.Join(s.Dir, WebhooksFile))
	want := `{"id":"wh_9","received_at":"2026-12-26T20:36:48.968Z","path":"/stripe","query":"x=1",` +
		`"headers":[{"name":"Content-Type","value":"application/json"}],` +
		`"body":"{\"html\":\"<b>&</b>\"}","body_encoding":"utf8","body_bytes":19}` + "\n"
	if string(raw) != want {
		t.Errorf("stored line =\n%s\nwant\n%s", raw, want)
	}
}

func TestAStoreFileThatCannotBeReadIsAnError(t *testing.T) {
	s := newStore(t)
	if err := os.Mkdir(filepath.Join(s.Dir, WebhooksFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.List(10); err == nil {
		t.Fatal("List succeeded with a directory where webhooks.jsonl should be")
	}
	if err := s.SaveWebhook(sample("wh_1", "a")); err == nil {
		t.Fatal("SaveWebhook succeeded with a directory where webhooks.jsonl should be")
	}
}
