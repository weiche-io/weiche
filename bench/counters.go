package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type counters map[string]uint64

func read(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	return string(data)
}
func number(s string) uint64 {
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		panic(err)
	}
	return n
}

// Read the network namespace of the container's first process. Never
// attribute the host's TCP counters to an individual gateway.
func (c counters) network(proc string) {
	for _, line := range strings.Split(read(proc+"/net/dev"), "\n") {
		iface, rest, ok := strings.Cut(line, ":")
		if !ok || strings.TrimSpace(iface) == "lo" {
			continue
		}
		fields := strings.Fields(rest)
		for i, name := range []string{"rx_bytes", "rx_packets", "rx_errors", "rx_drops", "tx_bytes", "tx_packets", "tx_errors", "tx_drops"} {
			c[name] += number(fields[i/4*8+i%4])
		}
	}
	lines := strings.Split(read(proc+"/net/snmp"), "\n")
	for i, line := range lines {
		if !strings.HasPrefix(line, "Tcp:") || !strings.Contains(line, "RetransSegs") {
			continue
		}
		vals := strings.Fields(lines[i+1])
		for j, key := range strings.Fields(line) {
			if key == "RetransSegs" || key == "CurrEstab" || key == "EstabResets" {
				c[key] = number(vals[j])
			}
		}
	}
}

func host() counters {
	fields := strings.Fields(strings.SplitN(read("/proc/stat"), "\n", 2)[0])
	var ticks uint64
	// Exclude idle, I/O wait, steal and already counted guest time.
	for _, i := range []int{1, 2, 3, 6, 7} {
		ticks += number(fields[i])
	}
	c := counters{"busy_ticks": ticks, "steal_ticks": number(fields[8])}
	for _, line := range strings.Split(read("/proc/meminfo"), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 1 && (fields[0] == "MemAvailable:" || fields[0] == "MemTotal:") {
			c[strings.TrimSuffix(fields[0], ":")+"_kib"] = number(fields[1])
		}
	}
	c.network("/proc")
	return c
}

func container(path string) counters {
	c := counters{"memory_bytes": number(strings.TrimSpace(read(path + "/memory.current")))}
	for _, line := range strings.Split(read(path+"/cpu.stat"), "\n") {
		if key, val, ok := strings.Cut(line, " "); ok {
			c[key] = number(val)
		}
	}
	pid := strings.Fields(read(path + "/cgroup.procs"))[0]
	c.network("/proc/" + pid)
	return c
}

// Run inside the disposable kind node. Match actual container IDs rather
// than pod name prefixes or stale cgroups left by a previous instance.
func observe(ids []string) {
	paths := map[string]string{}
	for _, pair := range ids {
		role, id, ok := strings.Cut(pair, "=")
		if !ok || len(id) != 64 || paths[role] != "" {
			panic("invalid or duplicate role")
		}
		err := filepath.WalkDir("/sys/fs/cgroup", func(path string, d os.DirEntry, err error) error {
			if err == nil && d.IsDir() && strings.Contains(d.Name(), id) {
				paths[role] = path
				return filepath.SkipAll
			}
			return err
		})
		if err != nil || paths[role] == "" {
			panic(fmt.Sprintf("missing cgroup for %s", role))
		}
	}
	for _, role := range []string{"controller", "weiche", "traefik", "origin", "nginx", "nginx-controller", "envoy", "envoy-controller", "envoy-shutdown"} {
		if paths[role] == "" {
			panic("missing " + role)
		}
	}
	enc := json.NewEncoder(os.Stdout)
	scan := bufio.NewScanner(os.Stdin)
	for scan.Scan() {
		samples := map[string]counters{}
		for role, path := range paths {
			samples[role] = container(path)
		}
		if err := enc.Encode(samples); err != nil {
			panic(err)
		}
	}
}
