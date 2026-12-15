package main

import (
	"fmt"
	"strconv"

	"github.com/weiche-io/weiche/bench/payload"
)

type scenario struct {
	Name, ALPN                 string
	Clients, Streams, Requests int
}

func scenarios(profile string) []scenario {
	if profile == "sweep" {
		var sweep []scenario
		for _, streams := range []int{1, 4, 16, 64} {
			sweep = append(sweep, scenario{fmt.Sprintf("h2-m%d", streams), "h2", 32, streams, 16384})
		}
		return sweep
	}
	return []scenario{
		{"persistent-h1", "http/1.1", 8, 1, 1024},
		{"persistent-h2", "h2", 8, 1, 1024},
		{"parallel-h2", "h2", 8, 16, 1024},
		{"fresh-h1", "http/1.1", 64, 1, 64},
	}
}

type trial struct {
	ID, Block int
	Gateway   string
	Scenario  scenario
	Command   []string
}

var candidates = [...]string{"Weiche", "Traefik", "Envoy", "NGINX"}
var targets = map[string]string{
	"Weiche": "127.0.0.1:30081", "Traefik": "127.0.0.1:30082",
	"Envoy": "127.0.0.1:30084", "NGINX": "127.0.0.1:30085",
}

func (t trial) id() string { return fmt.Sprintf("trial-%04d", t.ID) }

func (t trial) command() []string {
	s := t.Scenario
	protocol := "--alpn-list=h2"
	if s.ALPN == "http/1.1" {
		protocol = "--h1"
	}
	return []string{"h2load", "-t", "1", "-c", strconv.Itoa(s.Clients),
		"-m", strconv.Itoa(s.Streams), "-n", strconv.Itoa(s.Requests),
		protocol, "--connect-to=" + targets[t.Gateway], "-d", "post.txt",
		"--log-file=" + t.id() + ".tsv", "https://" + payload.Host + "/echo/" + t.id()}
}

// Each product occupies each position once per four blocks. Rotate the
// Williams design across workloads to balance immediate predecessors too.
func plan(profile string, blocks int) []trial {
	var trials []trial
	for block := 1; block <= blocks; block++ {
		for i, s := range scenarios(profile) {
			for _, shift := range []int{0, 1, 3, 2} {
				name := candidates[(block-1+i+shift)%len(candidates)]
				t := trial{ID: len(trials) + 1, Block: block, Gateway: name, Scenario: s}
				t.Command = t.command()
				trials = append(trials, t)
			}
		}
	}
	return trials
}
