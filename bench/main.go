// Command bench runs h2load against the four gateways and records the
// deployment, exact commands and resource counters for offline analysis.
package main

import (
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/weiche-io/weiche/bench/payload"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "observe" {
		observe(os.Args[2:])
		return
	}
	output := flag.String("out", "run", "new artifact directory")
	profile := flag.String("profile", protocolMatrix, protocolMatrix+" or "+streamLimits)
	blocks := flag.Int("blocks", 4, "paired blocks in multiples of four")
	ca := flag.String("ca", "cert.pem", "test certificate for preflight")
	engine := flag.String("kind", "docker", "kind provider (docker or podman)")
	flag.Parse()
	if (*engine != "docker" && *engine != "podman") || (*profile != protocolMatrix && *profile != streamLimits) ||
		*blocks < len(candidates) || *blocks%len(candidates) != 0 || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}

	version := command("h2load", "--version")
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(read(*ca))) {
		panic("invalid test root")
	}
	// h2load appends to existing TSV files. Never mix observations from different runs.
	check(os.Mkdir(*output, 0755))
	path := func(name string) string { return filepath.Join(*output, name) }
	check(os.WriteFile(path("post.txt"), []byte("!"), 0644))
	cluster := filepath.Join(command("git", "rev-parse", "--show-toplevel"), "bench", "cluster.py")
	stellio := command("python3", "-B", cluster, path("config.json"))
	runID := os.Getenv("GITHUB_RUN_ID")
	if runID == "" {
		runID = time.Now().UTC().Format("20060102T150405.000000000Z")
	} else {
		runID += "-" + os.Getenv("GITHUB_RUN_ATTEMPT")
	}
	trials := plan(*profile, *blocks)
	manifest := map[string]any{
		"Schema": "weiche.bench.h2load.v2", "ID": runID, "Profile": *profile, "Recorded": time.Now().UTC(),
		"Revision": command("git", "rev-parse", "HEAD"), "StellioRevision": stellio,
		"H2load": version, "Go": runtime.Version(), "Kernel": command("uname", "-srmo"),
		"ClientCPU": json.RawMessage(command("lscpu", "-J")), "TicksPerSecond": number(command("getconf", "CLK_TCK")),
		"Candidates": candidates, "Blocks": *blocks, "Trials": trials, "PayloadBytes": payload.Size,
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	check(err)
	check(os.WriteFile(path("manifest.json"), data, 0644))

	resources, err := os.Create(path("resources.jsonl"))
	check(err)
	defer func() { check(resources.Close()) }()
	m := monitor{origin: "127.0.0.1:30083", out: json.NewEncoder(resources)}
	m.connect(*engine)
	defer m.close()
	log, err := os.Create(path("observations.jsonl"))
	check(err)
	enc := json.NewEncoder(log)
	for _, t := range trials {
		fmt.Printf("%04d  %s  %s -> %s\n", t.ID, t.Gateway, t.Scenario.Name, t.Upstream)
		o := t.execute(*output, roots, &m)
		check(enc.Encode(o))
		if o.Failure != "" {
			fmt.Println(o.Failure)
		}
	}
	check(log.Close())
	command("python3", "-B", cluster, path("config.json"))
	check(os.WriteFile(path("complete"), []byte(runID+"\n"), 0644))
}
