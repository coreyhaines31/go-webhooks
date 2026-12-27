package webhooks

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Limits of the HTTP side.
const (
	// DefaultListLimit and MaxListLimit bound the page size of GET /webhooks.
	DefaultListLimit = 50
	MaxListLimit     = 500
	// MaxBodyBytes is the largest webhook body the relay accepts.
	MaxBodyBytes = 1 << 20
	// QueueCapacity is how many webhooks may wait to be forwarded. When the queue is full,
	// new webhooks are stored but answered 503.
	QueueCapacity = 1024
)

// Accepted is the body of a 202 answer to a received webhook.
type Accepted struct {
	ID           string `json:"id"`
	Stored       bool   `json:"stored"`
	ForwardingTo int    `json:"forwarding_to"`
}

// errorBody is the JSON body of an error answer.
type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// App is the relay's HTTP handler. It receives webhooks with POST on any path, stores them,
// and queues them on Jobs for the forwarding worker. GET /webhooks lists what it stored and
// GET /healthz answers "ok".
type App struct {
	Store *Store
	Log   *Logger
	// Token, when not empty, is the bearer token GET /webhooks requires.
	Token string
	// Destinations is how many destinations are configured. With none, webhooks are stored
	// but not queued.
	Destinations int
	Jobs         chan<- Job
	// NextSeq is the sequence number of the next webhook ID. It continues after a restart.
	NextSeq uint64
	// Now defaults to time.Now; tests replace it.
	Now func() time.Time

	mu sync.Mutex
}

// ListLimit returns the limit query parameter clamped to 1..MaxListLimit, or
// DefaultListLimit when it is missing or not a whole number.
func ListLimit(query string) int {
	for _, part := range strings.Split(query, "&") {
		name, value, ok := strings.Cut(part, "=")
		if !ok || name != "limit" {
			continue
		}
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return DefaultListLimit
		}
		return int(max(1, min(n, MaxListLimit)))
	}
	return DefaultListLimit
}

// WebhookID builds a webhook ID from the receive time in milliseconds and a sequence number,
// so IDs sort by arrival and stay unique across restarts.
func WebhookID(now time.Time, seq uint64) string {
	return fmt.Sprintf("wh_%d_%d", now.UnixMilli(), seq)
}

// bearerToken returns the token of an "Authorization: Bearer <token>" header. The scheme is
// matched ignoring case, and a token with spaces, control bytes or non-ASCII is refused.
func bearerToken(r *http.Request) (string, bool) {
	v := r.Header.Get("Authorization")
	if len(v) < 7 || !strings.EqualFold(v[:6], "bearer") || v[6] != ' ' {
		return "", false
	}
	token := strings.TrimLeft(v[7:], " ")
	if token == "" {
		return "", false
	}
	for i := 0; i < len(token); i++ {
		if token[i] <= ' ' || token[i] >= 0x7f {
			return "", false
		}
	}
	return token, true
}

// authorized reports whether r may read the stored webhooks. With no token configured anyone
// may; otherwise r must carry the same bearer token, compared in constant time.
func (a *App) authorized(r *http.Request) bool {
	if a.Token == "" {
		return true
	}
	given, ok := bearerToken(r)
	return ok && subtle.ConstantTimeCompare([]byte(given), []byte(a.Token)) == 1
}

// rawPathQuery returns the request path and query as the sender wrote them, without
// percent-decoding.
func rawPathQuery(r *http.Request) (string, string) {
	if strings.HasPrefix(r.RequestURI, "/") {
		path, query, _ := strings.Cut(r.RequestURI, "?")
		return path, query
	}
	return r.URL.EscapedPath(), r.URL.RawQuery
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := encodeJSON(v)
	if err != nil {
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(body[:len(body)-1]) // Drop the newline the encoder adds.
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{Code: code, Message: message})
}

func writeText(w http.ResponseWriter, status int, text string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	io.WriteString(w, text)
}

func wrongMethod(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeText(w, http.StatusMethodNotAllowed, "Method Not Allowed\n")
}

func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path, query := rawPathQuery(r)
	switch path {
	case "/healthz":
		if r.Method != http.MethodGet {
			wrongMethod(w, "GET")
			return
		}
		writeText(w, http.StatusOK, "ok\n")
	case "/webhooks":
		if r.Method != http.MethodGet {
			wrongMethod(w, "GET")
			return
		}
		a.list(w, r, query)
	default:
		if r.Method != http.MethodPost {
			wrongMethod(w, "POST")
			return
		}
		a.receive(w, r, path, query)
	}
}

// list answers GET /webhooks.
func (a *App) list(w http.ResponseWriter, r *http.Request, query string) {
	if !a.authorized(r) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "unauthorized", "send Authorization: Bearer <token>")
		return
	}
	listing, err := a.Store.List(ListLimit(query))
	if err != nil {
		a.Log.Say(fmt.Sprintf("error: could not read the store in %s: %v", a.Store.Dir, err))
		writeError(w, http.StatusInternalServerError, "store", "could not read the stored webhooks")
		return
	}
	writeJSON(w, http.StatusOK, listing)
}

func (a *App) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

// receive answers a received webhook: it stores it, then queues it for forwarding.
func (a *App) receive(w http.ResponseWriter, r *http.Request, path, query string) {
	if r.ContentLength > MaxBodyBytes {
		w.Header().Set("Connection", "close")
		writeText(w, http.StatusRequestEntityTooLarge, "Content Too Large\n")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeText(w, http.StatusRequestEntityTooLarge, "Content Too Large\n")
		} else {
			writeText(w, http.StatusBadRequest, "Bad Request\n")
		}
		return
	}
	if !utf8.ValidString(path) {
		writeError(w, http.StatusBadRequest, "bad_path", "the path is not valid UTF-8")
		return
	}
	headers := RequestHeaders(r)

	// IDs are taken and records written under one lock, so the file order matches the
	// ID order.
	a.mu.Lock()
	now := a.now()
	id := WebhookID(now, a.NextSeq)
	a.NextSeq++
	err = a.Store.SaveWebhook(NewWebhook(id, Timestamp(now), path, query, SafeToStore(headers), body))
	a.mu.Unlock()
	if err != nil {
		a.Log.Say(fmt.Sprintf("error: could not store webhook %s: %v", id, err))
		writeError(w, http.StatusInternalServerError, "store", "could not store the webhook")
		return
	}
	a.Log.Say(fmt.Sprintf("received POST %s (%d bytes) as %s", path, len(body), id))

	if a.Destinations == 0 {
		writeJSON(w, http.StatusAccepted, Accepted{ID: id, Stored: true, ForwardingTo: 0})
		return
	}
	select {
	case a.Jobs <- Job{ID: id, Path: path, Headers: Forwardable(headers), Body: body}:
		writeJSON(w, http.StatusAccepted, Accepted{ID: id, Stored: true, ForwardingTo: a.Destinations})
	default:
		a.Log.Say(fmt.Sprintf("error: forward queue is full; stored %s but did not queue it", id))
		writeError(w, http.StatusServiceUnavailable, "busy", "stored, but the forward queue is full; retry later")
	}
}
