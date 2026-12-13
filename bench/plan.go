package main

import (
	"fmt"
	"time"
)

// A fresh lane owns its own transport too. Sharing a single transport with
// MaxConnsPerHost set to one would serialize the handshake workload.
type scenario struct {
	Name, ALPN                 string
	Lanes, Streams, DeadlineMS int
	Fresh                      bool
}

var scenarios = []scenario{
	{"persistent-h1", "http/1.1", 128, 1, 20, false},
	{"persistent-h2", "h2", 8, 16, 20, false},
	{"full-handshake-h1", "http/1.1", 128, 1, 100, true},
	{"step-recovery-h2", "h2", 8, 16, 20, false},
}

type phase struct {
	Name          string
	Seconds, Rate int
}

type trial struct {
	ID, Block int
	Gateway   string
	Scenario  scenario
	Phases    []phase
}

var candidates = [...]string{"Weiche", "Traefik", "Envoy", "NGINX"}

// A Williams design balances both order and immediate predecessor.
// Rotate the starting row by scenario and rate, keeping each cell paired.
func order(block, scenario, rate int) []string {
	offset := block - 1 + scenario + rate
	names := make([]string, 0, len(candidates))
	for _, shift := range []int{0, 1, 3, 2} {
		names = append(names, candidates[(offset+shift)%len(candidates)])
	}
	return names
}

// Freeze the entire schedule before starting the first probe.
func plan(profile string, rates []int, blocks, streams int) []trial {
	warm, base, recovery := 30, 30, 60
	if profile != "pilot" {
		warm, base, recovery = 1, 2, 6
	}
	var trials []trial
	for block := 1; block <= blocks; block++ {
		for i, s := range scenarios {
			if profile == "sweep" {
				if s.Name != "persistent-h2" {
					continue
				}
				// Hold the number of TCP connections fixed when isolating
				// the client's maximum outstanding requests.
				s.Streams = streams
			}
			for j, rate := range rates {
				phases := []phase{{"warmup", warm, rate}}
				if s.Name == "step-recovery-h2" {
					phases = append(phases, phase{"baseline", base, rate}, phase{"burst", 2, rate * 4}, phase{"recovery", recovery, rate})
				} else {
					seconds := max(60, (10000+rate-1)/rate)
					if profile != "pilot" {
						seconds = 3
					}
					phases = append(phases, phase{"steady", seconds, rate})
				}
				for _, name := range order(block, i, j) {
					trials = append(trials, trial{len(trials) + 1, block, name, s, phases})
				}
			}
		}
	}
	return trials
}

const lagLimit = 5 * time.Millisecond

func (t trial) String() string {
	return fmt.Sprintf("%02d  %s  %s  %d req/s", t.ID, t.Gateway, t.Scenario.Name, t.Phases[0].Rate)
}
