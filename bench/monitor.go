package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

type monitor struct {
	origin  string
	cmd     *exec.Cmd
	trigger io.WriteCloser
	samples *json.Decoder
	out     *json.Encoder
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func command(args ...string) string {
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	check(err)
	return strings.TrimSpace(string(data))
}

func (m *monitor) connect(engine string) {
	if command("kubectl", "config", "current-context") != "kind-weiche-bench" {
		panic("expected kind-weiche-bench")
	}
	// Pod status order is unspecified. Record the shutdown sidecar separately
	// so that an image change cannot silently substitute its CPU for Envoy's.
	listing := command("kubectl", "get", "pods", "-l", "bench-role", "-o", `jsonpath={range .items[*]}{.metadata.labels.bench-role}{range .status.containerStatuses[*]}{" "}{.name}{"="}{.containerID}{end}{"\n"}{end}`)
	args := []string{"exec", "-i", "weiche-bench-control-plane", "/bench", "observe"}
	for _, line := range strings.Split(listing, "\n") {
		fields := strings.Fields(line)
		for _, entry := range fields[1:] {
			name, id, _ := strings.Cut(entry, "=containerd://")
			role := fields[0]
			if role == "envoy" && name == "shutdown-manager" {
				role = "envoy-shutdown"
			}
			args = append(args, role+"="+id)
		}
	}
	m.cmd = exec.Command(engine, args...)
	m.cmd.Stderr = os.Stderr
	var err error
	m.trigger, err = m.cmd.StdinPipe()
	check(err)
	pipe, err := m.cmd.StdoutPipe()
	check(err)
	m.samples = json.NewDecoder(pipe)
	check(m.cmd.Start())
	// Pay cgroup discovery costs before collecting any measurements.
	m.roles()
}

func (m *monitor) roles() map[string]counters {
	roles := map[string]counters{}
	_, err := fmt.Fprintln(m.trigger)
	check(err)
	check(m.samples.Decode(&roles))
	roles["client_host"] = host()
	var usage syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	roles["client"] = counters{
		"usage_usec":   uint64((usage.Utime.Nano() + usage.Stime.Nano()) / 1000),
		"peak_rss_kib": uint64(usage.Maxrss),
	}
	return roles
}

func (m *monitor) close() {
	check(m.trigger.Close())
	check(m.cmd.Wait())
}

func (m *monitor) attempts() int64 {
	c := http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	res, err := c.Get("http://" + m.origin + "/attempts")
	if err != nil {
		return -1
	}
	defer res.Body.Close()
	var n int64
	if _, err := fmt.Fscan(res.Body, &n); err != nil || res.StatusCode != 200 {
		return -1
	}
	return n
}

// Keep resource samples off the arrival loop. Save the observation interval
// itself so that collection skew and the cost of draining remain visible.
func (m *monitor) begin(id int, epoch time.Time) func() {
	sample := func(event string) {
		t := time.Since(epoch)
		roles := m.roles()
		check(m.out.Encode(map[string]any{"Trial": id, "Event": event, "From": t, "To": time.Since(epoch), "Roles": roles}))
	}
	sample("start")
	ticker := time.NewTicker(time.Second)
	end, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ticker.C:
				sample("tick")
			case <-end:
				return
			}
		}
	}()
	return func() { ticker.Stop(); close(end); <-done; sample("drained") }
}
