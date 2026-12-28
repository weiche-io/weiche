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

Both profiles offer only the hybrid X25519MLKEM768 key exchange on the
client side. This keeps the exchange and initial key share the same for
all four listeners, even when their default group preferences differ.
h2load also offers only TLS_AES_128_GCM_SHA256 for TLS 1.3. The shared
ECDSA certificate authenticates the listener. The two cleartext origin
protocols and the gateways' production TLS settings are unchanged.

| Profile | Client protocol | Clients (-c) | Max streams per client (-m) | Requests (-n) |
| --- | --- | ---: | ---: | ---: |
| protocol-matrix | HTTP/1.1 keep-alive | 8 | 1 | 1,024 |
| protocol-matrix | HTTP/2 | 8 | 1 | 1,024 |
| protocol-matrix | HTTP/2 | 8 | 16 | 1,024 |
| protocol-matrix | HTTP/1.1 fresh connections | 64 | 1 | 64 |
| http2-stream-limits | HTTP/2 | 32 | 1, 4, 16, 64 | 16,384 per setting |

The two upstreams use the same gateway order in each round and alternate
which runs first. Each CSV row represents one trial in execution order.
Each combination runs in four balanced orders. The Williams design gives
each gateway every position once and every directed pair of distinct
gateways one turn as adjacent neighbors. The audit checks order,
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

The CSV field `preflight_group` records the group negotiated on that Go
connection. The v3 audit requires X25519MLKEM768, checks the single-group
and cipher arguments of every measured command and checks the cipher in
h2load output. Some versions omit the hybrid group from their output.
An unsupported group fails the run. Older v2 artifacts used client
defaults and need the matching v2 audit.

Under load every request in a trial uses that same path and body. The
origin rejects a protocol mismatch with HTTP 505, invalidating the trial
in either profile. The audit checks h2load's TLS and ALPN, per-request
status, summary counts, and total data bytes for all-200 batches. A direct
origin counter brackets the batch. It must see between the number of
HTTP 200 responses and the number of started requests. These checks
cannot verify individual response contents, identify every retry, or
establish the protocol negotiated on every single socket.

A valid trial has complete, consistent evidence. A passing trial also
returns HTTP 200 for every planned request. A stream failure is logged
as -1. A request left unstarted by h2load has no log row. The audit
compares logged rows with completed streams and tracks unstarted
requests separately. The runner stops an individual process after 30 s.

Use rows with `paired=True` for comparisons. All four gateways must pass
every round for that client workload and upstream. The final deployment
check and POST data must also be valid.
Missing evidence, inconsistent counters or a failed preflight fail the
job. The `protocol-matrix` profile also requires every request to pass.
In `http2-stream-limits`, a fully documented overload remains a diagnostic
result. CI uploads only `results.csv`, including failed trials.

## Reading the measurements

- Requests/s is the rate printed by h2load. A failed trial can include
  unsuccessful requests in that rate. See `http200`.
- p50, p95 and p99 use nearest ranks of the logged HTTP 200 request
  durations in microseconds. These durations exclude TLS setup, including
  in the fresh-connection case. The process wall time includes it.
- Mean in flight divides the sum of logged durations by the interval
  from the earliest start to the latest end. This is an estimate of
  aggregate client concurrency. Wall-clock steps can distort it.
  h2load's TSV omits connection and stream IDs.
- `cpu_per_million` divides proxy container CPU seconds during the h2load process
  by millions of HTTP 200 responses. The observer samples at process
  boundaries and once per second. CPU includes setup, failures and drain.
  Host CPU includes the client, origin, kernel and unrelated tasks.
  Never add it to container costs. Client CPU comes from the child process.
- `other_http_statuses` lists non-200 status counts as `code=count` pairs.
  `stream_errors` counts streams logged as -1.

## Local run

On a prepared kind-weiche-bench cluster with the observer installed at
/bench in the node, use a fresh output directory. h2load appends to logs.
Use h2load linked against OpenSSL 3.5 or later with X25519MLKEM768 support.

```sh
target/runner -kind docker -ca "$CERT" -profile http2-stream-limits -out target/stream-limits
python3 -B bench/results.py target/stream-limits
```

Use `-kind podman` for a Podman cluster. The CSV is written to the run
directory. Raw measurements stay there for local inspection.
