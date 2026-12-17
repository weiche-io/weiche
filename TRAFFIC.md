# Downstream traffic timing

Capture is off by default. Set the following annotations on the Gateway
itself. Only the first annotation is required. The second shows the default.

```yaml
metadata:
  annotations:
    weiche.io/traffic-trace: "true"
    weiche.io/traffic-trace-sample-every: "100"
```

Use a proxy image built with Gateway capture support. All replicas of this
Gateway watch its metadata and apply changes independently without a pod
rollout. No Helm setting is required. To enable a short full-flow capture
and later stop it, run the following commands separately.

```sh
kubectl -n "$namespace" annotate gateway "$gateway" --overwrite \
  weiche.io/traffic-trace=true weiche.io/traffic-trace-sample-every=1

kubectl -n "$namespace" annotate gateway "$gateway" \
  weiche.io/traffic-trace- weiche.io/traffic-trace-sample-every-
```

Only the exact string `"true"` enables capture. Setting `"false"` or removing
the switch stops it. Invalid numeric options disable capture and produce a
warning. They do not stop forwarding. Valid values for
`sample-every` are 1–4294967295.

Each new downstream connection or UDP peer flow has probability
`1 / sample-every` of being selected. A 1% sample preserves individual
timings but misses most interactions between flows. Use 1 to measure
concurrency and bursts. Changing the policy ends the previous interval,
including ongoing flows. Existing connections keep forwarding and stay
outside the next interval. Identical settings leave the interval intact.

## Storage and export

the writer appends timing records (`.wct`) and research records (`.wcr`)
to one pair of files per capture interval. a restart, policy change or
recovery after a failed write starts a fresh pair. Weiche never truncates
or deletes old files. earlier numbered pairs remain readable. storage
quotas and archival belong to the operator. on a full volume the writer
reports errors and drops new samples while forwarding continues.

Stopping capture drains the queue and leaves the files available for
export. By default the proxy writes to `/var/lib/weiche-traffic` in its
writable container layer. Export before a container restart or pod
replacement. With a read-only root filesystem, mount a dedicated writable
directory for UID 65532. Operators can override the path through
`WEICHE_TRAFFIC_DIR`. Use a separate directory per replica. Gateway
annotations cannot choose file paths or attach volumes.

Export a live proxy's history to a local file. Repeat for each pod.

```sh
kubectl -n "$namespace" exec "$pod" -c proxy -- /usr/local/bin/weiche trace > "$pod.jsonl"
```

The command reads complete records from the files visible at export time.
Rows still queued, partially written tails and files retired before opening
can be absent. Repeated exports can overlap. To decode an archived directory
containing `traffic-*.wct` files, run the same binary locally on Linux.

```sh
WEICHE_TRAFFIC_DIR=/path/to/one-pod weiche trace > window.jsonl
```

## Interpreting a window

Each JSON line contains a version (`v`), capture interval token (`run`), Unix
start time in microseconds (`start_us`), monotonic offset in nanoseconds
(`t_ns`), connection identifier (`flow`), event number (`seq`), `protocol`,
`event`, `bytes` and `sample_every`. Each new interval gets its own token.
Group by `(run, flow)` and deduplicate by `seq`. For complete flows require
`open` at sequence zero, contiguous numbers and a final `close`. A close
also covers cancellation and errors. Use `t_ns` across flows in the same
run to reconstruct their relative timing. Wall clock alignment across
machines is approximate.

- `up` means bytes from the client. `down` means bytes sent to the client.
  `up_eof` and `down_eof` mark observed stream half-closes when available.
- `tcp` and `tls_passthrough` count client-side transfers after optional
  PROXY header processing. ClientHello bytes are counted once. the proxy
  reads cumulative downstream counters from the selected Stellio relay
  every 10 ms and accounts for the remaining bytes on successful drain.
  several operations may share one observation. short relays can have a
  single final observation. errors and cancellation may lose a partial
  interval. use the research outcome when selecting complete transfers.
- `http` counts socket I/O including headers. `https` counts ciphertext
  including the handshake. HTTP/2 streams share a connection.
- `udp` preserves datagram lengths including zero. adjacent datagrams
  for the same peer can share a send, with one admission decision per
  flow and a separate weighted backend draw and trace event per
  forwarded datagram. a flow ends at idle expiry, routing withdrawal
  or teardown.
- `h3` records request and response header markers and DATA lengths across
  a session. These events omit QUIC packet sizes and stream identifiers.

Timestamps describe when the proxy observed I/O. Buffering and scheduling
affect chunk sizes and gaps. The trace omits addresses, hostnames, paths,
header values and payloads. Restrict access to the files and exports because
sizes and timings can still reveal activity patterns.

Stellio workers enqueue events into a bounded queue. The background thread
batches writes and retries after storage errors. Capture is best effort.
After the first opt-in, `weiche_traffic_active` indicates whether the proxy
is sampling. Monitor `weiche_traffic_events_written_total`,
`weiche_traffic_events_dropped_total` and
`weiche_traffic_storage_errors_total` on the proxy metrics endpoint. Exclude intervals
with drops from concurrency measurements.


## Research export

the same Gateway switch enables both streams. with persistent storage
the old pod's directory remains readable after replacement. export both
streams together. the commands can see slightly different live tails.
keep sensitive exports private.

```sh
umask 077
kubectl -n "$namespace" exec "$pod" -c proxy -- /usr/local/bin/weiche trace > "$pod.trace.jsonl"
kubectl -n "$namespace" exec "$pod" -c proxy -- /usr/local/bin/weiche research > "$pod.research.jsonl"
```

join cumulative observations by (run, flow). check for missing opens,
closes and sequence gaps before interpreting a flow as complete.

### Measurement units

- `window` covers about one second of events drained by the writer.
  use `elapsed_ns` for the actual duration. `last` marks the final partial
  window. `live` includes all admission permits and `sampled_open` counts
  selected flows still open. `sampled_bytes` gives [up, down] pairs in
  v1 order (TCP, TLS passthrough, HTTP, HTTPS, UDP, H3). `sampled_bps`
  covers these bytes only. H3 counts DATA bytes. avoid extrapolating a
  1% sample to total network throughput or per-GiB CPU cost.
- `process_cpu_ns` covers all proxy threads. divide `host_busy_ticks`
  by `ticks_per_second` for whole-host CPU seconds including io-wq and
  unrelated workloads. `cgroup_usage_us` and `cgroup_throttled_us` come
  from the visible cgroup v2 root. unavailable counters are null. CPU
  model and kernel release are recorded without host identifiers.
- timing events remain v1. research v2 uses `policy: capacity`. the
  research exporter also passes through earlier v1 records. the archive
  accepts both versions in the same database. the `reservations` view
  joins physical release and terminal outcome by run and flow.
- `relay` covers a sampled TCP or TLS passthrough reservation. `elapsed_ns`
  starts at reservation. `steering.accept_ns` measures accept to reservation
  including protocol setup. `steering.dispatch_ns` measures reservation to
  adoption. `ingress` and `owner` are the accepting and executing workers.
  `relay_elapsed_ns` starts when the worker admits the relay. it excludes
  handoff, connect and prefix replay. it is null before admission and
  absent in older v2 records.
- `stage` identifies handoff, connect, prefix replay or relay. `active`
  checkpoints arrive roughly once a second during transfer. `ok` marks
  completion through both half-closes. `peer_closed` covers reset, abort,
  broken pipe and disconnected socket. `setup_failed`, `relay_failed` and
  `cancelled` are separate outcomes. `errno` is the Linux error number when
  available. neither a reset nor a cancellation reveals the intended size.
- only `final: true` gives complete transfer counters. an interrupted flow
  has the last known progress or null before the first observation. upload
  includes data buffered locally. download counts completed sends.
  `shared_enters` overlaps across connections. never sum it across flows.
  splice reports read and write waits. multishot reports starvation, short
  sends and final buffer counts (receive submissions, positive reads,
  recycled buffers). these totals include direct and multishot reads.
  `backpressured` indicates a blocked direction at observation time.
- `release` records `occupied_ns` through actual credit return. release
  can precede the application outcome or follow it after cancellation.
  use the join keys even when records arrive out of order. missing rows
  can indicate capture changes, queue overflow or incomplete live exports.
- `cpu` is the observing logical CPU. zero `l2_kib` or `max_khz` means
  sysfs did not provide that value. exclude windows with increases in
  drop or storage error counters. monitor `weiche_traffic_research_dropped_total`.

## admission and ring observations

each worker selects a resident ring at startup. worker indices modulo
four use multishot at 0 and 2, BPF splice at 1 and Rust splice at 3.
a single worker attempts multishot. failed setup falls back to Rust
splice. `workers.issuers` lists the active driver and any setup error.
`limit` equals physical `capacity` until shutdown, then drops to zero.
`reserved` includes handoff, setup and cancellation drain. `running`
counts submitted relays awaiting their last completion.

each direction on the multishot driver starts with a private 4 KiB
buffer. after draining a full read it can borrow a group of eight
16 KiB buffers until retirement. the worker reserves two groups per
eight relay slots, rounding up. directions without a group keep their
direct buffer. at 1024 slots this maps 41 MiB for TCP payloads and
descriptors across 256 groups. resident memory depends on use.

each raw UDP or HTTP/3 listener on each worker has a separate pool
of sixteen 64 KiB payload buffers. HTTP/3 preserves the GRO stride,
destination IP and ECN for Quinn. raw UDP leaves GRO disabled. both
listeners fall back to readiness when registration fails or the
kernel rejects multishot recvmsg. connected upstream UDP sockets use
readiness and a single reply buffer per peer.

the connection holds a global permit through physical release. after
route selection the accepting worker first tries to reserve a local
relay slot. if that fails, a remote worker needs both a free inbox
entry and a relay permit before connecting upstream. when no worker
can take the connection, `memory.capacity_rejected` increases.
existing relays stay on their worker through both half-closes.

no service history is collected. no source address, source port,
service hash or SNI is exported.

`memory` reports cumulative process counters including unsampled
transfers. use differences within one run. `rejected_total` counts
global permit refusals. `released` and `occupied_ns` advance on physical
release. changing capture does not affect admission.

### reading a worker window

the following four fields are cumulative per worker. `delta` contains
their changes from the previous recording window. the first window
has no baseline and reports a null delta.

- `data_cqes` counts successful payload completions. a transfer can
  contribute several completions. polls, controls, FIN and drain after
  failure do not contribute. each successful multishot UDP receive
  contributes one completion, even for an empty datagram or a GRO
  frame containing several datagrams. readiness reads contribute none.
- `carried_cqes` counts the subset already visible in the completion
  queue when the previous turn returned to Rust.
- `twice_cqes` counts the subset visible two returns ago.
- `queue_wait_floor_ns` sums the time from the earliest of these two
  confirmed observations to the start of the consuming turn. waiting
  within that turn and work still pending in the kernel are invisible.

compare the carried fraction and wait floor per completion only for
windows with data. a busy worker can keep up with arrivals. a growing
floor shows deferred processing of visible completions. CPU contention
requires separate evidence from process and cgroup readings.

`ready` and `delay_us` are peaks in the Rust ready queue and wake-to-poll
delay over the latest publication interval. `stalled` counts relays
with at least one blocked direction, once per relay. snapshots are
published on natural returns at roughly 20 ms intervals under load,
with a low-frequency refresh during active relays. `sample_age_ms`
indicates freshness. after two seconds the three instantaneous values
become null. cumulative counts remain available.

### monitoring without sampling

Prometheus exposes `weiche_relay_capacity_rejected_total` even with
capture disabled. monitor it alongside the global counter
`weiche_downstream_connections_rejected_total`. under
`weiche_relay_issuer_`, the four cumulative fields above have a
`_total` suffix. gauges include `capacity`, `limit`, `reserved`, `running`,
`sample_age_ms`, `ready`, `delay_us` and `stalled`. expired
instantaneous values are omitted. `info` labels the driver and fallback
status.
