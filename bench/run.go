package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/weiche-io/weiche/bench/payload"
)

// h2load records status and duration, not response contents. Verify one
// real POST to the same route and origin before starting the counters.
func (t trial) preflight(roots *x509.CertPool, o *observation) error {
	h2 := t.Scenario.ALPN == "h2"
	protocols := new(http.Protocols)
	protocols.SetHTTP1(!h2)
	protocols.SetHTTP2(h2)
	tr := &http.Transport{Protocols: protocols, TLSClientConfig: &tls.Config{
		RootCAs: roots, ServerName: payload.Host, MinVersion: tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{benchmarkGroup},
		NextProtos:       []string{t.Scenario.ALPN},
	}}
	defer tr.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", "https://"+targets[t.Gateway]+t.path(), strings.NewReader("!"))
	if err != nil {
		return err
	}
	req.Host = payload.Host
	res, err := tr.RoundTrip(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	// h2load can omit the hybrid group in its output. Keep the negotiated
	// group from the independently verified connection to this listener.
	o.PreflightGroup = res.TLS.CurveID.String()
	if res.TLS.CurveID != benchmarkGroup {
		return fmt.Errorf("negotiated %s, expected %s", o.PreflightGroup, benchmarkGroup)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, payload.Size+1))
	if err != nil {
		return err
	}
	if got, want := res.Header.Get("X-Bench-Upstream"), payload.Protocol[t.Upstream]; got != want {
		return fmt.Errorf("upstream protocol %q, expected %q (status %d)", got, want, res.StatusCode)
	}
	if res.StatusCode != 200 || res.TLS.NegotiatedProtocol != t.Scenario.ALPN ||
		(res.ProtoMajor == 2) != h2 || res.Header.Get("X-Bench-Route") != "bench" ||
		res.Header.Get("X-Bench-Origin") != "echo" || string(data) != payload.Body(t.id()) {
		return errors.New("unexpected preflight status, protocol, route or payload")
	}
	return nil
}

type observation struct {
	Trial                        int
	PreflightGroup               string
	Failure                      string
	OriginStart, OriginStop      int64
	ClientCPUUS, ClientMaxRSSKiB int64
	ElapsedNS                    int64
}

func (t trial) execute(dir string, roots *x509.CertPool, m *monitor) observation {
	o := observation{Trial: t.ID, OriginStart: -1, OriginStop: -1}
	if err := t.preflight(roots, &o); err != nil {
		o.Failure = "preflight: " + err.Error()
		return o
	}

	out, err := os.Create(filepath.Join(dir, t.id()+".txt"))
	check(err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, t.Command[0], t.Command[1:]...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, out, out
	o.OriginStart = m.attempts()
	stop := m.begin(t.ID, time.Now())
	start := time.Now()
	err = cmd.Run()
	o.ElapsedNS = time.Since(start).Nanoseconds()
	stop()
	o.OriginStop = m.attempts()
	check(out.Close())
	if err != nil {
		o.Failure = fmt.Sprintf("h2load: %v", err)
	}
	if state := cmd.ProcessState; state != nil {
		o.ClientCPUUS = (state.UserTime() + state.SystemTime()).Microseconds()
		o.ClientMaxRSSKiB = state.SysUsage().(*syscall.Rusage).Maxrss
	}
	return o
}
