package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/weiche-io/weiche/bench/payload"
)

const timeout = 4 * time.Second

// All timestamps in a row are nanoseconds from the same monotonic epoch.
// Zero means that a particular callback or stage was never reached.
type record struct {
	Trial, Seq, Lane          int
	Phase, Outcome            string
	TransportError            string `json:",omitempty"`
	Due, Decision, Start, End int64
	Inflight                  int
	trace
}

type trace struct {
	Connect, Connected, TLS, Handshake, Acquired, Written, First int64
	Status, Bytes, Writes, Handshakes                            int
	Reused, Resumed                                              bool
	ALPN                                                         string
}

func transport(roots *x509.CertPool, s scenario) *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(s.ALPN == "http/1.1")
	protocols.SetHTTP2(s.ALPN == "h2")
	return &http.Transport{
		Protocols: protocols, DisableCompression: true, DisableKeepAlives: s.Fresh,
		MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1,
		TLSClientConfig: &tls.Config{
			RootCAs: roots, ServerName: payload.Host, MinVersion: tls.VersionTLS13,
			MaxVersion: tls.VersionTLS13, NextProtos: []string{s.ALPN},
		},
	}
}

// Callbacks can outlive RoundTrip when a dial is cancelled. Take a locked
// copy at completion so that an abandoned dial cannot change the archive.
func probe(t *http.Transport, epoch time.Time, target, id string, r record) record {
	ctx, cancel := context.WithDeadline(context.Background(), epoch.Add(time.Duration(r.Due)+timeout))
	defer cancel()
	var stamps trace
	var mu sync.Mutex
	stamp := func(p *int64) {
		mu.Lock()
		*p = time.Since(epoch).Nanoseconds()
		mu.Unlock()
	}
	hooks := &httptrace.ClientTrace{
		ConnectStart: func(_, _ string) { stamp(&stamps.Connect) },
		ConnectDone: func(_, _ string, e error) {
			if e == nil {
				stamp(&stamps.Connected)
			}
		},
		TLSHandshakeStart: func() { stamp(&stamps.TLS) },
		TLSHandshakeDone: func(_ tls.ConnectionState, e error) {
			if e == nil {
				mu.Lock()
				stamps.Handshake = time.Since(epoch).Nanoseconds()
				stamps.Handshakes++
				mu.Unlock()
			}
		},
		GotConn: func(c httptrace.GotConnInfo) {
			mu.Lock()
			stamps.Acquired = time.Since(epoch).Nanoseconds()
			stamps.Reused = c.Reused
			mu.Unlock()
		},
		WroteRequest: func(i httptrace.WroteRequestInfo) {
			if i.Err == nil {
				mu.Lock()
				stamps.Written = time.Since(epoch).Nanoseconds()
				stamps.Writes++
				mu.Unlock()
			}
		},
		GotFirstResponseByte: func() { stamp(&stamps.First) },
	}
	// A single-use POST body prevents transport replays on reused sockets.
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, hooks), "POST", "https://"+target+"/echo/"+id, io.NopCloser(strings.NewReader("!")))
	if err != nil {
		panic(err)
	}
	req.ContentLength = 1
	req.Host = payload.Host
	response, err := t.RoundTrip(req)
	if err == nil {
		data, readErr := io.ReadAll(io.LimitReader(response.Body, payload.Size+1))
		response.Body.Close()
		mu.Lock()
		stamps.Bytes = len(data)
		stamps.Status = response.StatusCode
		stamps.Resumed = response.TLS.DidResume
		stamps.ALPN = response.TLS.NegotiatedProtocol
		mu.Unlock()
		h := response.Header
		switch {
		case readErr != nil:
			err = readErr
		case response.TLS.NegotiatedProtocol != t.TLSClientConfig.NextProtos[0] ||
			(response.ProtoMajor == 2) != (response.TLS.NegotiatedProtocol == "h2"):
			r.Outcome = "protocol"
		case response.StatusCode == 429 || response.StatusCode == 503:
			r.Outcome = "rejected"
		case response.StatusCode != 200:
			r.Outcome = "http_error"
		case h.Get("X-Bench-Route") != "bench":
			r.Outcome = "wrong_route"
		case h.Get("X-Bench-Origin") != "echo":
			r.Outcome = "wrong_origin"
		case h.Get("X-Bench-Upstream") != "HTTP/1.1":
			r.Outcome = "upstream_protocol"
		case string(data) != payload.Body(id):
			r.Outcome = "wrong_body"
		default:
			r.Outcome = "correct"
		}
	}
	r.End = time.Since(epoch).Nanoseconds()
	mu.Lock()
	r.trace = stamps
	mu.Unlock()
	switch {
	case errors.Is(err, context.DeadlineExceeded) || (r.End-r.Due > int64(timeout) && (r.Outcome == "" || r.Outcome == "correct")):
		r.Outcome = "timeout"
	case errors.Is(err, syscall.ECONNREFUSED):
		r.Outcome = "refused"
	case err != nil && r.TLS != 0 && r.Handshake == 0:
		r.Outcome = "tls_error"
	case err != nil && r.Acquired == 0:
		r.Outcome = "connect_error"
	case err != nil:
		r.Outcome = "io_error"
		r.TransportError = transportError(err)
	case r.Writes > 1 || r.Resumed || (t.DisableKeepAlives && (r.Reused || r.Handshakes != 1)):
		r.Outcome = "transport_contract"
	}
	return r
}

// Reduce errors to stable categories. Go wraps HTTP/2 GOAWAY in a
// non-replayable POST error, so no exported sentinel is available.
// Never put arbitrary error text, addresses or server debug data in a run.
func transportError(err error) string {
	switch {
	case strings.Contains(err.Error(), "GOAWAY"):
		return "h2_goaway"
	case errors.Is(err, syscall.ECONNRESET):
		return "reset"
	case errors.Is(err, syscall.EPIPE):
		return "broken_pipe"
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return "eof"
	case strings.Contains(err.Error(), "REFUSED_STREAM"):
		return "h2_refused_stream"
	default:
		return "other"
	}
}
