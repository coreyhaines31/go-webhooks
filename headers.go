// Package webhooks is a small webhook relay. It receives webhooks over HTTP, stores each one
// in a local JSON Lines file, forwards it to the configured destinations with a few retries,
// and lists what it stored.
//
// The go-webhooks command in cmd/go-webhooks wires these pieces into one binary.
package webhooks

import (
	"net/http"
	"sort"
	"strings"
)

// Header is one request header as received.
type Header struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Redacted is what the store writes in place of a sensitive header's value.
const Redacted = "[redacted]"

// sensitiveNames are header names whose values are credentials or session state.
var sensitiveNames = []string{"cookie", "set-cookie", "x-api-key", "api-key", "apikey"}

// sensitiveParts mark a header name as carrying a secret, such as Authorization,
// X-Auth-Token, X-Hub-Signature-256 or X-Client-Secret.
var sensitiveParts = []string{"auth", "token", "secret", "password", "signature", "session"}

// hopByHop headers describe the incoming connection, not the webhook. The relay drops them
// when forwarding; the HTTP client sets its own.
var hopByHop = map[string]bool{
	"host":              true,
	"connection":        true,
	"keep-alive":        true,
	"proxy-connection":  true,
	"te":                true,
	"trailer":           true,
	"transfer-encoding": true,
	"upgrade":           true,
	"content-length":    true,
	"expect":            true,
}

// RequestHeaders returns every header of r: Host first, then the other names in sorted
// order, each with its values in the order they arrived. Go's net/http keeps headers in a
// map and canonicalizes their names, so the original order and casing are not available.
func RequestHeaders(r *http.Request) []Header {
	out := []Header{}
	if r.Host != "" {
		out = append(out, Header{Name: "Host", Value: r.Host})
	}
	names := make([]string, 0, len(r.Header))
	for name := range r.Header {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		for _, v := range r.Header[name] {
			out = append(out, Header{Name: name, Value: v})
		}
	}
	return out
}

// IsSensitive reports whether a header's value should be redacted before it is stored.
func IsSensitive(name string) bool {
	n := strings.ToLower(name)
	for _, s := range sensitiveNames {
		if n == s {
			return true
		}
	}
	for _, part := range sensitiveParts {
		if strings.Contains(n, part) {
			return true
		}
	}
	return false
}

// SafeToStore returns the headers to store: every header, in order, with sensitive values
// replaced by Redacted so a reader of the store can still see that the header was sent.
func SafeToStore(headers []Header) []Header {
	out := make([]Header, 0, len(headers))
	for _, h := range headers {
		if IsSensitive(h.Name) {
			h.Value = Redacted
		}
		out = append(out, h)
	}
	return out
}

// Forwardable returns the headers to send to destinations: every header except hop-by-hop
// and framing headers. Signature headers pass through unchanged so destinations can still
// verify the sender.
func Forwardable(headers []Header) []Header {
	out := make([]Header, 0, len(headers))
	for _, h := range headers {
		if !hopByHop[strings.ToLower(h.Name)] {
			out = append(out, h)
		}
	}
	return out
}

// validHeader reports whether a header can be sent: the name is an RFC 9110 token and the
// value has no control bytes other than horizontal tab.
func validHeader(name, value string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 0x80 || !isTokenChar(c) {
			return false
		}
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

func isTokenChar(c byte) bool {
	if 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' {
		return true
	}
	return strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0
}
