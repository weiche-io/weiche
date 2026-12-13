# HTTPS gateway comparison

Run the manual **bench** workflow. It creates a disposable, single-node
kind cluster with four GatewayClasses and one shared HTTPRoute.
Each proxy has one replica limited to two CPUs and 1 GiB of memory.

| Product | Data plane and CPU scope |
| --- | --- |
| Weiche | Checked-out revision, two Stellio workers. Controller sampled separately. |
| Traefik Proxy v3.8.0 | GOMAXPROCS follows the CPU limit. Controller in the proxy process. |
| Envoy Gateway v1.10.1 | Envoy v1.40.2, two workers. Controller and shutdown manager sampled separately. |
| NGINX Gateway Fabric 2.9.2 | Two NGINX workers. Proxy container includes its agent. Controller sampled separately. |

The job builds Weiche with the GitHub revision of Stellio pinned in
Cargo.lock. Both the controller and proxy use that image, tagged with
the full Weiche commit and loaded directly into kind. Before sending
requests, the client checks the image identities and reads both worker
startup events from the live proxy. After the run it checks the Pod UIDs,
container IDs, image IDs, restart counts and effective configuration.
This keeps the startup evidence usable after container logs rotate.

All four proxies run without per-request access logs. Weiche keeps
worker startup logs enabled. The proxy log filter is recorded in the
effective configuration.

The workload exercises TLS termination and HTTP routing on Stellio.
The worker events also record the resident TCP relay driver and whether
setup fell back to Rust splice. Transparent TCP forwarding is outside
the scope of this HTTPRoute comparison.

The install uses the standard Gateway API bundle in this repository,
plus the product-specific CRDs. A run requires every parent controller
to accept the current HTTPRoute generation and resolve its references.
Each proxy pod must be ready and each Gateway programmed. Configuration,
image identities and restart counts are checked again after the run.

Download and unpack the artifact, then open `index.html`. Rebuild the
report from the same checkout with Python 3.11+ and the `zstd` CLI.

```sh
python3 -B bench/report.py /path/to/unpacked-artifact
```

The report command exits unsuccessfully for incomplete runs, invalid
trials, wrong responses and smoke request failures. Slow responses remain
visible. CI uploads the available evidence even on failure. A hosted run
checks deployment and measurement correctness. It cannot establish
capacity, a speedup or a product ranking.

## Request contract

All gateways terminate TLS 1.3 with the same certificate for
`bench.example.test` and forward to the same HTTP/1.1 service. A one-byte
POST has a unique path, no replayable body and no configured retry policy.
Each request must return HTTP 200, negotiated ALPN, a route header, the
origin and upstream protocol markers and all 1,024 bytes derived from
its request ID. Reading stops at the first excess byte. A direct origin
counter brackets each measured window, independent of the client write
count. Its aggregate delta can detect excess attempts but cannot identify
every upstream replay in the presence of concurrent failures.

| Scenario | Client limits | Timely response |
| --- | --- | --- |
| Persistent H1 | 128 lanes × one request | ≤ 20 ms |
| Persistent H2 | 8 lanes × 16 concurrent requests | ≤ 20 ms |
| Fresh TLS H1 | 128 independent lanes, no reuse or resumption | ≤ 100 ms |
| H2 burst | Same H2 limits, two seconds at 4× rate | ≤ 20 ms |

Each lane has a separate transport and at most one connection at a time.
Every lane receives a real preflight request. The burst shares its
connection pool across all phases. The smoke schedule uses four balanced
rounds, one second of warmup and three measured
seconds at 128 requests/s. Burst trials instead run for 2 + 2 + 6 seconds.
The warmup drains separately. All phase boundaries use the client's
monotonic clock.

The four rounds form a Williams design. For each rate and scenario, each
product appears once in each position. Each of the twelve possible
ordered pairs of distinct gateways appears once as immediate neighbors.
The initial row rotates between workloads. An incomplete or unbalanced
schedule fails the offline audit.

Choose **sweep** for a short persistent HTTP/2 diagnostic at 512, 2,048
and 8,192 requests/s. Each rate runs in all four orders, using the same
short warmup and measurement as smoke. These absolute loads are probes.
A missed slot or failed warmup can indicate a client bottleneck.
Report the problem and keep the full trial. Avoid inferring a gateway
capacity bound from a point that the client could not deliver.

For a concurrency sensitivity check, repeat the same rate with
`-profile sweep -rates 32768 -streams 16` and then `-streams 64`, using
distinct output directories. Eight TCP lanes give 128 or 512 total
outstanding request slots. This is a client admission limit, not the
peer's negotiated stream setting. Differences between these diagnostic
runs can also include order and host noise. Do not combine their data.

The schedule follows the [open workload model](https://www.usenix.org/legacy/events/nsdi06/tech/full_papers/schroeder/schroeder.pdf).
Slots are evenly spaced at absolute offsets. Every slot more than 5 ms
late at admission is recorded as missed. A full pool produces a separate
miss. There is no backlog of unsent jobs. A started request has four
seconds from its intended arrival to finish. The client stops generating
new work at the end of the schedule, then drains. Time to validation
includes scheduler delay, waiting for a connection and reading the body.

Timely throughput divides the number of correct responses within budget
by scheduled seconds. A qualifying point needs at least 99% timely among
scheduled requests, no wrong responses, at most 0.1% failures among
started requests and valid measurement. Misses, stalled recording and
inconsistent accounting invalidate a trial. Each second of recovery is
judged separately. Recovery starts at the first of five consecutive
qualifying seconds after the burst. A null recovery value means no
confirmed recovery within the observation period.

## Evidence

- `manifest.json` freezes the ordered plan, both Git revisions, run ID, timing
  limits and client environment. `config.json` records the running images,
  chart versions, Gateway API release, resources, Gateway and Route
  configuration and worker observations. The client writes the `complete`
  marker only after a successful second check of the configuration.
- `requests.jsonl.zst` contains a terminal row per slot in completion
  order. Group by `Trial` and `Seq`. Negative sequences identify
  preflight probes. `Lane` identifies the logical transport. Timestamp
  fields are nanosecond offsets from the epoch in `boundaries.jsonl`.
  Zero means a stage was not reached. The logical sequence is independent
  of HTTP/2 wire stream numbering. Records classify transport
  failures such as HTTP/2 GOAWAY without storing arbitrary error strings.
  No replay follows a written POST.
- `resources.jsonl` records cumulative CPU, throttling, memory, network
  and TCP counters at trial boundaries and once a second. CPU s/M uses
  proxy CPU seconds through drain per million timely responses, including
  CPU spent on errors. Host ticks include unrelated activity, kernel work
  and the client. Do not add them to process or cgroup costs.
- `trials.jsonl` and `windows.jsonl` include the count breakdown and
  nearest-rank latency quantiles. `histograms.jsonl.zst` has exact,
  sparse microsecond buckets rounded up by outcome and stage. Merge
  bucket counts before computing a percentile. Burst windows are 100 ms,
  all others one second. `summary.json` carries per-trial results and ranges
  across rounds at each rate. Incomplete or incorrect points have no
  range. The range of p99 values is the spread between trials. It carries
  no confidence claim. Never average individual percentiles.

## Longer diagnostic runs

To extend the measurement on the same isolated cluster, run this from
the checkout used to build and install the gateway. The client requires
the `kind-weiche-bench` context, the configured NodePorts and the observer
installed in the kind node. Choose `-kind podman` for a Podman cluster.

```sh
target/client -kind docker -profile pilot -blocks 4 -rates 250,500,1000 \
  -ca "$CERT" -out /tmp/gateway-pilot
python3 -B bench/report.py /tmp/gateway-pilot
```

Pilots warm up for 30 seconds and measure at least 60 seconds and 10,000
scheduled requests per steady trial. The burst schedule is 30 + 2 + 60
seconds. Before publishing a comparison, calibrate the client and
origin independently, isolate the machines, collect all node costs,
freeze a common rate grid and run independent paired repetitions.
The current preview deliberately makes no capacity inference.

## Local archive

Unpack each artifact under `SITE/runs/RUN_ID/`. Keep each run in its
own directory. Generate the static landing page with
`python3 -B bench/catalog.py SITE`. This reads the per-run manifests and
summaries and leaves individual reports unchanged. Only v2 runs with
verified Stellio workers appear in the index.
The index includes failed measurements with their diagnostic flags.
