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
requests, the runner checks the image identities and reads both worker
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

## Workloads

[h2load](https://nghttp2.org/documentation/h2load.1.html) generates all
measured traffic. Each trial starts one process with one client thread
and a fixed request count. This is a closed-loop load. As responses slow
down the client issues fewer requests per second. No fixed arrival rate,
missed arrival count, recovery time or sustainable capacity is inferred.

Each profile runs every client workload twice per round. The gateway
forwards `/h1` over HTTP/1.1 and `/h2` over cleartext HTTP/2 (h2c).
The same origin serves HTTP/1.1 on 8080 and HTTP/2 on 8081. Separate
destinations prevent TCP port exhaustion on one protocol from consuming
the other's port space. Only 8081 sets `appProtocol: kubernetes.io/h2c`.
TLS terminates at the gateway.

| Profile | Client protocol | Clients (-c) | Max streams per client (-m) | Requests (-n) |
| --- | --- | ---: | ---: | ---: |
| protocol-matrix | HTTP/1.1 keep-alive | 8 | 1 | 1,024 |
| protocol-matrix | HTTP/2 | 8 | 1 | 1,024 |
| protocol-matrix | HTTP/2 | 8 | 16 | 1,024 |
| protocol-matrix | HTTP/1.1 fresh connections | 64 | 1 | 64 |
| http2-stream-limits | HTTP/2 | 32 | 1, 4, 16, 64 | 16,384 per setting |

The two upstreams use the same gateway order in each round and alternate
which runs first. Results are grouped by client workload and upstream.
Each combination runs in four balanced orders. The Williams design gives
each gateway every position once and every directed pair of distinct
gateways one turn as adjacent neighbors. The offline audit checks order,
pairing, command arguments and workload identity. A trial includes
connection setup, a finite batch and shutdown. There is no steady-state
warmup. Trials share a kind node, client host, origin and network.
Connection churn and resource pressure can carry over between trials.
An overloaded client, origin or host can limit all four products.

## What is verified

Before each process, the runner sends a separate one-byte POST. It checks
certificate trust, TLS 1.3, ALPN, response status, route and origin headers,
the observed upstream protocol and the entire 1 KiB trial-specific body.
Preflight connections are closed before the measured process starts.

Under load every request in a trial uses that same path and body. The
origin rejects a protocol mismatch with HTTP 505, invalidating the trial
in either profile. The report checks h2load's TLS and ALPN, per-request
status, summary counts, and total data bytes for all-200 batches. A direct
origin counter brackets the batch. It must see between the number of
HTTP 200 responses and the number of started requests. These checks
cannot verify individual response contents, identify every retry, or
establish the protocol negotiated on every single socket.

A valid trial has complete, consistent evidence. A passing trial also
returns HTTP 200 for every planned request. A stream failure is logged
as -1. A request left unstarted by h2load has no log row. The report
compares logged rows with completed streams and tracks unstarted
requests separately. The runner stops an individual process after 30 s.

The report withholds a workload's four ranges if any round failed or
the final deployment check is missing. Trial details remain visible.
Missing evidence, inconsistent counters or a failed preflight fail the
job. The `protocol-matrix` profile also requires every request to pass.
In `http2-stream-limits`, a fully documented overload remains a diagnostic
result. CI retains available files on failure.

## Reading the measurements

- Requests/s is the rate printed by h2load. A failed trial can include
  unsuccessful requests in that rate. See the HTTP 200 column.
- p50, p95 and p99 use nearest ranks of the logged HTTP 200 request
  durations in microseconds. These durations exclude TLS setup, including
  in the fresh-connection case. The process wall time includes it.
- Mean in flight divides the sum of logged durations by the interval
  from the earliest start to the latest end. This is an estimate of
  aggregate client concurrency. Wall-clock steps can distort it.
  h2load's TSV omits connection and stream IDs.
- CPU s/M divides proxy container CPU seconds during the h2load process
  by millions of HTTP 200 responses. The observer samples at process
  boundaries and once per second. CPU includes setup, failures and drain.
  Host CPU includes the client, origin, kernel and unrelated tasks.
  Never add it to container costs. Client CPU comes from the child process.
- Ranges show the smallest and largest trial values. No confidence
  interval, product ranking or isolated Stellio speedup is claimed.

## Reproduction

Unpack the artifact and open index.html. manifest.json includes the
h2load version and argument vector for every trial. Each trial-NNNN.txt
contains the original output and trial-NNNN.tsv contains the client
start timestamp, status and elapsed microseconds. config.json records
the deployment. observations.jsonl and resources.jsonl record origin
counts, process costs and raw resource counters. The complete marker
binds the final configuration check to the run ID.

Use Python 3.11+ to regenerate summary.json, summary.md and the HTML.
The offline report does not need a cluster or h2load. To index several
runs, unpack each under SITE/runs/RUN_ID/ and build the catalog.

```sh
python3 -B bench/report.py SITE/runs/RUN_ID
python3 -B bench/catalog.py SITE
```

To repeat a command, use the same live cluster and a new working
directory. h2load appends to existing log files. Reproduce the first
`protocol-matrix` trial against Weiche with these arguments.

```sh
printf '!' > post.txt
h2load -t 1 -c 8 -m 1 -n 1024 --h1 --connect-to=127.0.0.1:30081 \
  -d post.txt --log-file=trial-0001.tsv https://bench.example.test/h1/echo/trial-0001
```

For the entire experiment, the bench workflow installs nghttp2-client
on Ubuntu 24.04, builds the runner and origin, and deploys the gateways.
On an identically prepared kind-weiche-bench cluster, with the runner
also copied into the node as /bench, run from the checkout root.

```sh
target/runner -kind docker -ca "$CERT" -profile http2-stream-limits -out target/stream-limits
python3 -B bench/report.py target/stream-limits
```

Use -kind podman for a Podman cluster. Each run requires a new output
directory. The v2 h2load manifest and summary record the upstream per
trial. Older HTML reports can still be opened directly.
