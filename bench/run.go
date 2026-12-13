package main

import (
	"crypto/x509"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Completion order is arbitrary. Phase and sequence are assigned on the
// arrival clock before admission and remain stable even across the burst.
type run struct {
	trial
	epoch    time.Time
	target   string
	clients  []*http.Transport
	busy     []chan struct{}
	workers  sync.WaitGroup
	inFlight atomic.Int32
	output   chan<- record
	stalled  atomic.Bool
}

type boundary struct {
	Trial                        int
	Epoch                        time.Time
	Warmup, Start, Stop, Drained int64
	OriginStart, OriginStop      int64
	WriterBlocked                bool
	Failure                      string
}

func (r *run) emit(row record) {
	select {
	case r.output <- row:
	default:
		r.stalled.Store(true)
		r.output <- row
	}
}

func (r *run) request(row record) record {
	id := fmt.Sprintf("%d-%d-%d", r.epoch.UnixNano(), r.ID, row.Seq)
	return probe(r.clients[row.Lane], r.epoch, r.target, id, row)
}

// Skip expired slots. Never wait for a free lane, move the phase boundary
// or turn a delayed burst into additional recovery traffic.
func (r *run) send(p phase, start time.Duration, seq *int) {
	for i := 0; i < p.Rate*p.Seconds; i++ {
		due := start + time.Duration(i)*time.Second/time.Duration(p.Rate)
		time.Sleep(due - time.Since(r.epoch))
		row := record{Trial: r.ID, Phase: p.Name, Seq: *seq, Due: int64(due), Lane: -1, Inflight: int(r.inFlight.Load())}
		*seq = *seq + 1
		row.Decision = time.Since(r.epoch).Nanoseconds()
		if time.Duration(row.Decision)-due > lagLimit {
			row.Outcome = "missed_lag"
			r.emit(row)
			continue
		}
		for k := 0; k < len(r.clients); k++ {
			lane := (row.Seq + k) % len(r.clients)
			select {
			case r.busy[lane] <- struct{}{}:
				row.Lane = lane
			default:
				continue
			}
			break
		}
		if row.Lane < 0 {
			row.Outcome = "missed_full"
			r.emit(row)
			continue
		}
		row.Inflight = int(r.inFlight.Add(1))
		r.workers.Go(func() {
			defer func() { <-r.busy[row.Lane]; r.inFlight.Add(-1) }()
			row.Decision = time.Since(r.epoch).Nanoseconds()
			if time.Duration(row.Decision)-due > lagLimit {
				row.Outcome = "missed_lag"
			} else {
				row.Start = row.Decision
				row = r.request(row)
			}
			r.emit(row)
		})
	}
}

func (r *run) execute(roots *x509.CertPool, monitor *monitor) boundary {
	r.epoch = time.Now()
	b := boundary{Trial: r.ID, Epoch: r.epoch.UTC(), OriginStart: -1, OriginStop: -1}
	s := r.Scenario
	defer func() {
		for _, c := range r.clients {
			c.CloseIdleConnections()
		}
	}()
	for i := 0; i < s.Lanes; i++ {
		r.clients = append(r.clients, transport(roots, s))
		r.busy = append(r.busy, make(chan struct{}, s.Streams))
		now := time.Since(r.epoch).Nanoseconds()
		row := r.request(record{Trial: r.ID, Phase: "preflight", Seq: -1 - i, Lane: i, Due: now, Decision: now, Start: now})
		r.emit(row)
		if row.Outcome != "correct" {
			b.Failure = "preflight " + row.Outcome
			return b
		}
	}
	var seq int
	b.Warmup = time.Since(r.epoch).Nanoseconds()
	warm := r.Phases[0]
	r.send(warm, time.Duration(b.Warmup), &seq)
	time.Sleep(time.Duration(b.Warmup) + time.Duration(warm.Seconds)*time.Second - time.Since(r.epoch))
	r.workers.Wait()

	b.OriginStart = monitor.attempts()
	stop := monitor.begin(r.ID, r.epoch)
	start := time.Since(r.epoch)
	b.Start = int64(start)
	for _, p := range r.Phases[1:] {
		r.send(p, start, &seq)
		start += time.Duration(p.Seconds) * time.Second
	}
	b.Stop = int64(start)
	time.Sleep(start - time.Since(r.epoch))
	r.workers.Wait()
	b.Drained = time.Since(r.epoch).Nanoseconds()
	stop()
	b.OriginStop = monitor.attempts()
	b.WriterBlocked = r.stalled.Load()
	return b
}
