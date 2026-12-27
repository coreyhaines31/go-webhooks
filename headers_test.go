package webhooks

import (
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// findHeader returns the first header named name, ignoring case.
func findHeader(headers []Header, name string) (string, bool) {
	for _, h := range headers {
		if strings.EqualFold(h.Name, name) {
			return h.Value, true
		}
	}
	return "", false
}

func TestRequestHeadersKeepsEveryValueWithHostFirst(t *testing.T) {
	r := httptest.NewRequest("POST", "http://relay.test/hook", strings.NewReader("{}"))
	r.Header.Add("X-Multi", "one")
	r.Header.Add("X-Multi", "two")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer abc")

	got := RequestHeaders(r)
	want := []Header{
		{"Host", "relay.test"},
		{"Authorization", "Bearer abc"},
		{"Content-Type", "application/json"},
		{"X-Multi", "one"},
		{"X-Multi", "two"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("headers = %v, want %v", got, want)
	}
}

func TestCredentialsAndSignaturesAreRedactedWhateverTheirCase(t *testing.T) {
	hs := []Header{
		{"AUTHORIZATION", "Bearer abc"},
		{"X-Hub-Signature-256", "sha256=f00"},
		{"Stripe-Signature", "t=1,v1=f00"},
		{"Cookie", "session=1"},
		{"X-Api-Key", "k"},
		{"X-Gitlab-Token", "t"},
		{"apikey", "k2"},
		{"X-Client-Secret", "s"},
		{"X-Session-Id", "s1"},
		{"Content-Type", "application/json"},
		{"X-GitHub-Event", "push"},
		{"Idempotency-Key", "idem-1"},
	}
	stored := SafeToStore(hs)
	if len(stored) != len(hs) {
		t.Fatalf("stored %d headers, want %d", len(stored), len(hs))
	}
	for i := 0; i < 9; i++ {
		if stored[i].Name != hs[i].Name || stored[i].Value != Redacted {
			t.Errorf("header %d = %v, want %s redacted", i, stored[i], hs[i].Name)
		}
	}
	for i := 9; i < len(hs); i++ {
		if stored[i] != hs[i] {
			t.Errorf("header %d = %v, want it unchanged", i, stored[i])
		}
	}
	if hs[0].Value != "Bearer abc" {
		t.Error("SafeToStore changed its input")
	}
}

func TestForwardingDropsConnectionHeadersButKeepsAuthAndSignatures(t *testing.T) {
	hs := []Header{
		{"Host", "relay.test"},
		{"Content-Length", "2"},
		{"Transfer-Encoding", "chunked"},
		{"Connection", "keep-alive"},
		{"Expect", "100-continue"},
		{"Authorization", "Bearer abc"},
		{"X-Hub-Signature-256", "sha256=f00"},
		{"Content-Type", "application/json"},
	}
	want := []Header{
		{"Authorization", "Bearer abc"},
		{"X-Hub-Signature-256", "sha256=f00"},
		{"Content-Type", "application/json"},
	}
	if got := Forwardable(hs); !reflect.DeepEqual(got, want) {
		t.Fatalf("forwardable = %v, want %v", got, want)
	}
}

func TestValidHeader(t *testing.T) {
	cases := []struct {
		name, value string
		ok          bool
	}{
		{"X-Good", "yes", true},
		{"X-Tab", "a\tb", true},
		{"X-Bad", "a\x01b", false},
		{"X-Newline", "a\nb", false},
		{"X-Del", "a\x7fb", false},
		{"Bad Name", "v", false},
		{"", "v", false},
		{"X-Ünicode", "v", false},
	}
	for _, c := range cases {
		if got := validHeader(c.name, c.value); got != c.ok {
			t.Errorf("validHeader(%q, %q) = %v, want %v", c.name, c.value, got, c.ok)
		}
	}
}
