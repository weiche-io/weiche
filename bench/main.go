// Command bench runs a paired load schedule against preconfigured gateways.
// The manifest and raw streams are the inputs to the offline report.
package main

import (
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "observe" {
		observe(os.Args[2:])
		return
	}
	output := flag.String("out", "run", "new output directory")
	profile := flag.String("profile", "smoke", "smoke, sweep or pilot")
	rates := flag.String("rates", "", "comma-separated requests/s (128, or 512,2048,8192 in sweep)")
	streams := flag.Int("streams", 16, "max in-flight requests per HTTP/2 connection in sweep")
	blocks := flag.Int("blocks", 4, "paired blocks, in multiples of four")
	ca := flag.String("ca", "cert.pem", "test certificate or root")
	engine := flag.String("kind", "docker", "kind provider (docker or podman)")
	flag.Parse()
	if (*engine != "docker" && *engine != "podman") || (*profile != "smoke" && *profile != "pilot" && *profile != "sweep") || *blocks < len(candidates) || *blocks%len(candidates) != 0 || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	// The CLI and the hosted workflow must offer identical default loads.
	if *rates == "" {
		*rates = "128"
		if *profile == "sweep" {
			*rates = "512,2048,8192"
		}
	}
	// Do not silently change the fixed smoke or pilot concurrency.
	if *streams < 1 || *streams > 1024 || (*profile != "sweep" && *streams != 16) {
		panic("streams must be 1..1024 and can only be changed in sweep")
	}
	var grid []int
	for _, s := range strings.Split(*rates, ",") {
		rate, err := strconv.Atoi(s)
		check(err)
		if rate < 1 || rate > 1000000 || (len(grid) > 0 && grid[len(grid)-1] >= rate) {
			panic("rates must increase within 1..1000000")
		}
		grid = append(grid, rate)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(read(*ca))) {
		panic("invalid test root")
	}
	targets := map[string]string{
		"Weiche": "127.0.0.1:30081", "Traefik": "127.0.0.1:30082",
		"Envoy": "127.0.0.1:30084", "NGINX": "127.0.0.1:30085",
	}
	trials := plan(*profile, grid, *blocks, *streams)
	check(os.Mkdir(*output, 0755))
	path := func(name string) string { return filepath.Join(*output, name) }
	// Require the same checkout and both live Stellio workers for every profile.
	cluster := filepath.Join(command("git", "rev-parse", "--show-toplevel"), "bench", "cluster.py")
	stellio := command("python3", cluster, path("config.json"))
	runID := os.Getenv("GITHUB_RUN_ID")
	if runID == "" {
		runID = time.Now().UTC().Format("20060102T150405.000000000Z")
	} else {
		runID += "-" + os.Getenv("GITHUB_RUN_ATTEMPT")
	}
	manifest := map[string]any{
		"Schema": "weiche.bench.v2", "ID": runID, "Profile": *profile, "Recorded": time.Now().UTC(),
		"Revision": command("git", "rev-parse", "HEAD"), "Go": runtime.Version(),
		"ClientCPU": json.RawMessage(command("lscpu", "-J")), "Kernel": command("uname", "-srmo"),
		"Clock": "monotonic ns from each trial epoch", "TicksPerSecond": number(command("getconf", "CLK_TCK")),
		"Candidates": candidates, "Order": "Williams, four treatments",
		"StellioRevision": stellio, "Trials": trials, "Rates": grid, "Blocks": *blocks,
		"LagLimitNS": lagLimit, "TimeoutNS": timeout, "TLS": "1.3", "Upstream": "HTTP/1.1",
		"PayloadBytes": 1024, "MinTimely": 0.99, "MaxError": 0.001, "RecoveryWindows": 5,
		"Arrival": "deterministic, constant within each phase", "ClientRetries": 0, "Method": "POST", "Publication": "diagnostic only",
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	check(err)
	check(os.WriteFile(path("manifest.json"), data, 0644))

	resources, err := os.Create(path("resources.jsonl"))
	check(err)
	defer func() { check(resources.Close()) }()
	monitor := monitor{origin: "127.0.0.1:30083", out: json.NewEncoder(resources)}
	monitor.connect(*engine)
	defer monitor.close()

	// A single ordered stream per trial allows bounded-memory replay.
	// Keep a valid compressed prefix if a later trial is interrupted.
	edges, err := os.Create(path("boundaries.jsonl"))
	check(err)
	defer func() { check(edges.Close()) }()
	raw, err := os.Create(path("requests.jsonl.zst"))
	check(err)
	defer func() { check(raw.Close()) }()
	for _, t := range trials {
		fmt.Println(t)
		z := exec.Command("zstd", "-q", "-1", "-c")
		z.Stdout = raw
		z.Stderr = os.Stderr
		pipe, err := z.StdinPipe()
		check(err)
		check(z.Start())
		rows := make(chan record, 8192)
		done := make(chan struct{})
		go func() {
			defer close(done)
			enc := json.NewEncoder(pipe)
			for row := range rows {
				check(enc.Encode(row))
			}
		}()
		r := run{trial: t, target: targets[t.Gateway], output: rows}
		b := r.execute(roots, &monitor)
		close(rows)
		<-done
		check(pipe.Close())
		check(z.Wait())
		check(json.NewEncoder(edges).Encode(b))
		if b.Failure != "" {
			fmt.Println(b.Failure)
		}
	}
	command("python3", cluster, path("config.json"))
	check(os.WriteFile(path("complete"), []byte(runID+"\n"), 0644))
}
