// Package sink is a local webhook destination for tests and manual runs. It listens on
// 127.0.0.1, records every request, and answers with a fixed or scripted status.
package sink

import (
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
)

// Options configures a sink.
type Options struct {
	// Port to listen on; 0 picks a free one.
	Port int
	// FailFirst makes the first FailFirst requests get 500 and later ones 200.
	FailFirst int
	// Status, when not 0, is the answer to every request.
	Status int
	// OnRequest, when set, is called with each request after it is recorded.
	OnRequest func(Request)
}

// Request is one request a sink received.
type Request struct {
	Path   string
	Header http.Header
	Body   []byte
	Status int
}

// Sink is a running destination.
type Sink struct {
	srv  *http.Server
	ln   net.Listener
	mu   sync.Mutex
	reqs []Request
}

// Start starts a sink on 127.0.0.1.
func Start(opts Options) (*Sink, error) {
	ln, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(opts.Port)))
	if err != nil {
		return nil, err
	}
	s := &Sink{ln: ln}
	s.srv = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		n := len(s.reqs) + 1
		status := http.StatusOK
		switch {
		case opts.Status != 0:
			status = opts.Status
		case n <= opts.FailFirst:
			status = http.StatusInternalServerError
		}
		rec := Request{Path: r.URL.RequestURI(), Header: r.Header.Clone(), Body: body, Status: status}
		s.reqs = append(s.reqs, rec)
		s.mu.Unlock()
		if opts.OnRequest != nil {
			opts.OnRequest(rec)
		}
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(status)
	})}
	go s.srv.Serve(ln)
	return s, nil
}

// Port is the port the sink listens on.
func (s *Sink) Port() int { return s.ln.Addr().(*net.TCPAddr).Port }

// URL is the address to forward to: http://127.0.0.1:<port>/in.
func (s *Sink) URL() string { return "http://127.0.0.1:" + strconv.Itoa(s.Port()) + "/in" }

// Requests returns the requests received so far, oldest first.
func (s *Sink) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Request(nil), s.reqs...)
}

// Close stops the sink.
func (s *Sink) Close() error { return s.srv.Close() }
