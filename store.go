package webhooks

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unicode/utf8"
)

// The two append-only JSON Lines files in the data directory. WebhooksFile gets one line per
// received webhook; DeliveriesFile gets one line per finished forward.
const (
	WebhooksFile   = "webhooks.jsonl"
	DeliveriesFile = "deliveries.jsonl"
)

// Webhook is one received webhook, as stored. Body is the body text when it is valid UTF-8
// (BodyEncoding "utf8"), otherwise standard base64 (BodyEncoding "base64").
type Webhook struct {
	ID           string   `json:"id"`
	ReceivedAt   string   `json:"received_at"`
	Path         string   `json:"path"`
	Query        string   `json:"query"`
	Headers      []Header `json:"headers"`
	Body         string   `json:"body"`
	BodyEncoding string   `json:"body_encoding"`
	BodyBytes    int      `json:"body_bytes"`
}

// Delivery is the outcome of forwarding one webhook to one destination, after any retries.
type Delivery struct {
	WebhookID   string `json:"webhook_id"`
	Destination string `json:"destination"`
	OK          bool   `json:"ok"`
	// Status is the last HTTP status the destination answered, or 0 when it never answered.
	Status   int `json:"status"`
	Attempts int `json:"attempts"`
	// Error says why the last attempt failed; it is empty when OK.
	Error      string `json:"error"`
	FinishedAt string `json:"finished_at"`
}

// Listed is a stored webhook with the deliveries recorded for it so far.
type Listed struct {
	Webhook    Webhook    `json:"webhook"`
	Deliveries []Delivery `json:"deliveries"`
}

// Listing is the body of a GET /webhooks answer.
type Listing struct {
	Total    int      `json:"total"`
	Webhooks []Listed `json:"webhooks"`
}

// Timestamp formats t as RFC 3339 UTC with as many fractional digits as it needs.
func Timestamp(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// NewWebhook builds the stored record for a webhook body, choosing the body encoding.
func NewWebhook(id, receivedAt, path, query string, headers []Header, body []byte) Webhook {
	if headers == nil {
		headers = []Header{}
	}
	w := Webhook{
		ID:         id,
		ReceivedAt: receivedAt,
		Path:       path,
		Query:      query,
		Headers:    headers,
		BodyBytes:  len(body),
	}
	if utf8.Valid(body) {
		w.Body, w.BodyEncoding = string(body), "utf8"
	} else {
		w.Body, w.BodyEncoding = base64.StdEncoding.EncodeToString(body), "base64"
	}
	return w
}

// Store reads and appends the two JSON Lines files in Dir. Appends are serialized, and each
// line is written with a single write so a crash leaves at most one cut-short line.
type Store struct {
	Dir string
	mu  sync.Mutex
}

// encodeJSON encodes v without escaping <, > and &, which webhook bodies often contain.
func encodeJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil // Encode ends the value with "\n".
}

func (s *Store) appendLine(name string, v any) error {
	line, err := encodeJSON(v)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := os.OpenFile(filepath.Join(s.Dir, name), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(line); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// SaveWebhook appends w to WebhooksFile.
func (s *Store) SaveWebhook(w Webhook) error { return s.appendLine(WebhooksFile, w) }

// SaveDelivery appends d to DeliveriesFile.
func (s *Store) SaveDelivery(d Delivery) error { return s.appendLine(DeliveriesFile, d) }

// readLines returns the non-empty lines of a store file, or none when it does not exist yet.
func (s *Store) readLines(name string) ([][]byte, error) {
	data, err := os.ReadFile(filepath.Join(s.Dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, line := range bytes.Split(data, []byte("\n")) {
		if len(bytes.TrimSpace(line)) > 0 {
			out = append(out, line)
		}
	}
	return out, nil
}

// Webhooks returns every stored webhook, oldest first. A line that does not decode, such as
// one cut short by a crash, is skipped.
func (s *Store) Webhooks() ([]Webhook, error) {
	lines, err := s.readLines(WebhooksFile)
	if err != nil {
		return nil, err
	}
	out := []Webhook{}
	for _, line := range lines {
		var w Webhook
		if json.Unmarshal(line, &w) != nil || w.ID == "" {
			continue
		}
		if w.Headers == nil {
			w.Headers = []Header{}
		}
		out = append(out, w)
	}
	return out, nil
}

// Deliveries returns every stored delivery, oldest first, skipping lines that do not decode.
func (s *Store) Deliveries() ([]Delivery, error) {
	lines, err := s.readLines(DeliveriesFile)
	if err != nil {
		return nil, err
	}
	out := []Delivery{}
	for _, line := range lines {
		var d Delivery
		if json.Unmarshal(line, &d) != nil || d.WebhookID == "" {
			continue
		}
		out = append(out, d)
	}
	return out, nil
}

// List returns the newest limit webhooks, newest first, each with its deliveries.
func (s *Store) List(limit int) (Listing, error) {
	all, err := s.Webhooks()
	if err != nil {
		return Listing{}, err
	}
	deliveries, err := s.Deliveries()
	if err != nil {
		return Listing{}, err
	}
	byID := map[string][]Delivery{}
	for _, d := range deliveries {
		byID[d.WebhookID] = append(byID[d.WebhookID], d)
	}
	l := Listing{Total: len(all), Webhooks: []Listed{}}
	for i := len(all) - 1; i >= 0 && len(l.Webhooks) < limit; i-- {
		mine := byID[all[i].ID]
		if mine == nil {
			mine = []Delivery{}
		}
		l.Webhooks = append(l.Webhooks, Listed{Webhook: all[i], Deliveries: mine})
	}
	return l, nil
}

// CountWebhooks returns how many webhooks are stored. The relay continues its ID sequence
// from here on restart.
func (s *Store) CountWebhooks() (int, error) {
	all, err := s.Webhooks()
	return len(all), err
}
