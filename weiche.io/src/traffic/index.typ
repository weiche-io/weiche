#import "/page.typ": article
#import "meta.typ"

#show: article.with(meta)

= Enable, store and export <capture>

== Activate on a Gateway <activate>

Capture is off by default. Set the annotations below on the Gateway itself. Only
the first annotation is required, and the second shows the default sampling
rate.

```yaml
metadata:
  annotations:
    weiche.io/traffic-trace: "true"
    weiche.io/traffic-trace-sample-every: "100"
```

All replicas of the Gateway watch its metadata and apply changes independently
without a pod rollout. No Helm setting is required, and Gateway annotations
cannot choose file paths or attach volumes.

The commands below use the `public` Gateway in `edge-gateways` from the #link(
  "../guide/",
)[guide]. Run the following command for a short capture of all new flows.

```sh
kubectl -n edge-gateways annotate gateway public --overwrite \
  weiche.io/traffic-trace=true weiche.io/traffic-trace-sample-every=1
```

Remove both annotations when the observation period ends.

```sh
kubectl -n edge-gateways annotate gateway public \
  weiche.io/traffic-trace- weiche.io/traffic-trace-sample-every-
```

Only the exact string `"true"` enables capture. Setting `"false"` or removing
the annotation stops it. Valid values for `weiche.io/traffic-trace-sample-every`
are `1`–`4294967295`. Invalid numeric values disable capture and log a warning
without interrupting forwarding.

Each new downstream connection or UDP peer flow has probability
`1 / sample-every` of being selected. The default `100` (a 1% sample) preserves
individual flow timings while reducing output, though it misses most
interactions between flows. Set `1` to capture every flow when measuring
concurrency or bursts.

Changing the policy ends the previous capture interval, including ongoing flows.
Existing connections keep forwarding and remain outside the next interval.
Identical settings leave the active interval intact so unrelated route updates
do not split flows or start new files.

== Storage and retention <storage>

The same Gateway switch enables both streams. A background writer appends timing
records (`.wct`) and research records (`.wcr`) to one numbered pair of files
(`traffic-<index>.wct` and `traffic-<index>.wcr`) per uninterrupted capture
interval.

There is no file rotation on size. A restart, policy change or recovery after a
failed write starts a fresh numbered pair. Weiche never truncates or deletes old
files, and earlier pairs remain readable. Storage quotas, retention and archival
belong to the operator.

By default the proxy writes to `/var/lib/weiche-traffic` in its writable
container layer, creating the directory with mode `0700` and files with mode
`0600`. Export before a container restart or pod replacement unless you mount
persistent storage. With a read-only root filesystem, mount a dedicated writable
directory for UID `65532`. Override the path with `WEICHE_TRAFFIC_DIR` and give
each replica its own directory. Setting `WEICHE_TRAFFIC_DIR` alone never enables
capture. With persistent storage, an old pod's directory remains readable after
replacement.

Stellio workers enqueue events into bounded queues. A single background writer
thread shares the proxy's background CPU with logging and metrics, batching
writes and retrying after storage errors. Capture is best effort. On a full
volume or write error, the writer reports errors and drops new samples while
forwarding continues. Stopping capture drains the queues and leaves the files
available for export.

== Export and privacy <export>

Export both streams together from each proxy replica pod. Set `umask 077` so
local exports stay private.

```sh
umask 077
pods=$(kubectl -n edge-gateways get pods \
  -l gateway.networking.k8s.io/gateway-name=public \
  -o jsonpath='{.items[*].metadata.name}')
for pod in $pods; do
  kubectl -n edge-gateways exec "$pod" -c proxy -- \
    /usr/local/bin/weiche trace > "$pod.trace.jsonl"
  kubectl -n edge-gateways exec "$pod" -c proxy -- \
    /usr/local/bin/weiche research > "$pod.research.jsonl"
done
```

Each command reads complete records from the files visible when it opens them.
Rows still queued, partially written tails and files moved away before opening
can be absent. Live exports of the two streams can see slightly different tails,
and repeated exports can overlap.

To decode an archived per-pod directory containing `traffic-*.wct` and
`traffic-*.wcr` files locally on Linux, run the same binary with
`WEICHE_TRAFFIC_DIR`.

```sh
umask 077
WEICHE_TRAFFIC_DIR=/path/to/one-pod weiche trace > window.trace.jsonl
WEICHE_TRAFFIC_DIR=/path/to/one-pod weiche research > window.research.jsonl
```

Both streams omit IP addresses, ports, hostnames, SNI, service names, service
hashes, request paths, header values and payloads. No service history is
collected. CPU model and kernel release are recorded without host identifiers.
Restrict access to capture directories and exports anyway, because transfer
sizes and timings can still reveal activity patterns.

= Timing records <timing>

`weiche trace` emits one v1 JSON line per downstream timing event.

```json
{"v":1,"run":"0123456789abcdef","start_us":1764378123000000,"t_ns":4201500,"flow":1,"seq":0,"protocol":"tcp","event":"open","bytes":0,"sample_every":1}
```

#table(
  columns: 2,
  table.header([Field], [Meaning]),
  [`v`], [Timing record format version (`1`).],
  [`run`], [16-hex-character capture interval ID, unique to each interval.],
  [`start_us`],
  [Unix timestamp in microseconds recorded once at recorder startup, shared
    across policy changes within a pod process.],

  [`t_ns`], [Monotonic offset in nanoseconds relative to `start_us`.],
  [`flow`], [Process-local opaque connection or UDP peer identifier.],
  [`seq`],
  [Zero-based per-flow event number, allocated before enqueueing so drops appear
    as sequence gaps.],

  [`protocol`],
  [Downstream protocol (`tcp`, `tls_passthrough`, `http`, `https`, `udp` or
    `h3`).],

  [`event`],
  [Event marker (`open`, `up`, `down`, `up_eof`, `down_eof`, `close`, `request`
    or `response`).],

  [`bytes`],
  [Observed byte count (`0` for lifecycle and header markers, or empty UDP
    datagrams).],

  [`sample_every`], [Sampling denominator active for this interval.],
)

Group timing rows by `(run, flow)` and deduplicate by `seq` across overlapping
exports. To select complete flows, require `open` at `seq` `0`, contiguous
sequence numbers and a final `close`. A `close` event also covers cancellation
and errors.

Use `t_ns` across flows in the same `run` to reconstruct relative timing.
Wall-clock alignment across pods or machines is approximate. Timestamps record
when the proxy observed I/O, so kernel buffering and scheduling affect chunk
sizes and gaps.

`up` counts bytes received from the client and `down` counts bytes sent to the
client. `up_eof` and `down_eof` mark observed stream half-closes when available.

== Protocol differences <protocols>

#table(
  columns: 2,
  table.header([Protocol], [What is recorded]),
  [`tcp`, `tls_passthrough`],
  [Counts client-side transfers after optional PROXY protocol header processing.
    The trace counts the ClientHello once, even when the proxy replays it
    upstream. The proxy reads cumulative downstream counters from the selected
    Stellio relay every 10 ms and accounts for remaining bytes on successful
    drain. Several operations may share one observation, and short relays can
    produce a single final observation. Errors and cancellation can lose a
    partial interval, so check the research `relay` outcome when selecting
    complete transfers.],

  [`http`],
  [Counts cleartext socket I/O including HTTP headers. HTTP/2 streams share one
    `flow`.],

  [`https`],
  [Counts socket ciphertext including the TLS handshake. HTTP/2 streams share
    one `flow`.],

  [`udp`],
  [Preserves datagram lengths including zero-byte datagrams. Adjacent datagrams
    for the same peer can share a batched send, with one admission decision per
    peer flow and a separate weighted backend draw and trace event per forwarded
    datagram. A flow ends at idle expiry, routing withdrawal or teardown.],

  [`h3`],
  [Records `request` and `response` header markers and `up` and `down` DATA
    lengths across a QUIC session. Events omit QUIC packet sizes and individual
    stream identifiers.],
)

= Research windows <research>

While timing events remain v1, `weiche research` emits v2 JSON lines with
`policy` set to `"capacity"`. Each v2 record sets `kind` to `"window"`,
`"relay"` or `"release"` and shares `run`, `start_us` and `t_ns` with the timing
stream. Only `window` records include `runtime` (set to `"stellio"`). The
exporter streams complete JSON lines directly from `.wcr` files, so earlier v1
lines in retained files pass through unchanged.

A `window` record covers about one second of events drained by the writer.

#table(
  columns: 2,
  table.header([Field], [Meaning]),
  [`elapsed_ns`, `last`],
  [Actual duration of the window in nanoseconds (use `elapsed_ns` as the rate
    denominator) and a boolean marking the final partial window of an
    interval.],

  [`live`, `limit`, `rejected_total`],
  [Active global downstream admission permits (including unsampled traffic), the
    global permit limit and cumulative global permit refusals.],

  [`sampled_open`, `sampled_new`, `sampled_transfers`],
  [Selected flows currently open, selected flows opened in this window and
    `[up, down]` transfer event counts.],

  [`sampled_bytes`, `sampled_bps`],
  [Six `[up, down]` byte pairs in v1 protocol order (`tcp`, `tls_passthrough`,
    `http`, `https`, `udp`, `h3`) and bits per second covering those bytes only.
    For `h3`, only DATA bytes are counted.],

  [`process_cpu_ns`],
  [CPU time in nanoseconds across all proxy threads during the window, or `null`
    when unavailable.],

  [`host_busy_ticks`, `ticks_per_second`],
  [Whole-host busy CPU ticks over the window and clock ticks per second. Divide
    `host_busy_ticks` by `ticks_per_second` for whole-host CPU seconds including
    `io-wq` and unrelated workloads.],

  [`cgroup_usage_us`, `cgroup_throttled_us`],
  [CPU usage and throttle time in microseconds from the visible cgroup v2 root,
    or `null` when unavailable.],

  [`cpu_model`, `kernel`],
  [CPU model name and kernel release, without host identifiers.],

  [`dropped_total`, `research_dropped_total`, `storage_errors_total`],
  [Cumulative writer drop and storage error totals at window flush.],

  [`memory`, `workers`],
  [Process-wide TCP and TLS relay totals and per-worker ring snapshots.],
)

Avoid extrapolating a 1% sample (`sample_every` set to `100`) to total network
throughput or per-GiB CPU cost. Exclude windows where `dropped_total`,
`research_dropped_total` or `storage_errors_total` increase.

== Cumulative process totals <memory>

The `memory` object inside each `window` record reports cumulative process
counters across every routed TCP and TLS passthrough connection, including
unsampled transfers. Take differences between windows within one `run`, because
admissions and outcomes can land in different windows. Changing capture settings
does not affect admission.

#table(
  columns: 2,
  table.header([Field], [Meaning]),
  [`capacity_rejected`],
  [`memory.capacity_rejected` counts routed connections refused when no worker
    had capacity to accept a reservation.],

  [`admissions`, `handoffs`],
  [Total relay reservations granted and the subset handed off to another
    worker.],

  [`completed`, `peer_closed`, `setup_failed`, `relay_failed`, `cancelled`],
  [Mutually exclusive terminal outcomes across all routed streams.],

  [`released`, `occupied_ns`],
  [Physical releases and total reservation occupancy in nanoseconds, both
    advancing on physical credit return.],
)

See #link("../architecture/#relay-drivers")[Stellio relay drivers and buffer
  pools] for how workers select drivers, reserve local or remote slots and size
their buffers.

= Relay lifecycle <relay>

Sampled TCP and TLS passthrough reservations emit `relay` observations and a
separate `release` record. Join timing rows, `relay` observations and `release`
records by `(run, flow)`. Check for missing `open`, `close` and `seq` gaps
before interpreting a flow as complete. Missing rows can indicate capture policy
changes, queue overflow or incomplete live exports.

An external archive can store both v1 and v2 records. Its `reservations` view
joins release and terminal relay records by `(run, flow)`. The Weiche CLI only
exports the records.

== Relay observations <relay-observations>

Active checkpoints arrive roughly once a second during transfer, followed by a
terminal observation when the relay completes, fails or is cancelled.

#table(
  columns: 2,
  table.header([Field], [Meaning]),
  [`elapsed_ns`, `relay_elapsed_ns`, `period_ms`],
  [`elapsed_ns` starts at reservation. `relay_elapsed_ns` starts when the
    executing worker admits the relay to its ring, excluding handoff, connect
    and prefix replay (`null` before admission and absent in older v2 records).
    `period_ms` is the relay polling period (`10`).],

  [`steering`],
  [`steering.accept_ns` measures accept to reservation including protocol setup.
    `steering.dispatch_ns` measures reservation to adoption (`null` if dropped
    before adoption). `ingress` and `owner` identify the accepting and executing
    workers.],

  [`stage`],
  [Stage at observation (`handoff`, `connect`, `prefix` for prefix replay or
    `relay`).],

  [`state`, `final`, `errno`],
  [`active` marks periodic checkpoints. `ok` marks completion through both
    half-closes and sets `final` to `true`. `peer_closed` covers reset, abort,
    broken pipe and disconnected socket. `setup_failed`, `relay_failed` and
    `cancelled` are separate outcomes. `errno` holds the Linux error number when
    available.],

  [`relay_strategy`, `concurrency`],
  [Active driver label (`bpf-multishot-drained`, `bpf-splice-64k` or
    `splice-4k`) and concurrent relays on that worker at admission (`null`
    before admission).],

  [`upload`, `download`, `up_eof`, `down_eof`],
  [Cumulative client-to-upstream and upstream-to-client byte counts and observed
    half-closes. `upload` includes data buffered locally. `download` counts
    completed sends.],

  [`shared_enters`, `completions`, `backpressured`],
  [Shared ring enters over a successfully drained relay (`null` otherwise),
    cumulative completion count and whether a direction was blocked at
    observation time.],

  [`read_waits`, `write_waits`], [Splice driver read and write wait counters.],

  [`starved`, `short_sends`, `buffers`],
  [Multishot driver buffer starvation count, short send count and final
    `buffers` triple `[receive_submissions, positive_reads, recycled_buffers]`
    on a drained multishot relay, covering both direct and multishot reads.],

  [`cpu`, `l2_kib`, `max_khz`],
  [Observing logical CPU and its sysfs cache and frequency values. Zero `l2_kib`
    or `max_khz` means sysfs did not provide that value.],
)

Only records with `final` set to `true` provide complete transfer counters. An
interrupted flow reports its last observed progress, or `null` before the first
observation. Neither a reset nor a cancellation reveals the intended transfer
size. `shared_enters` overlaps across concurrent connections on the ring, so
never sum it across flows.

== Physical release <release>

Each sampled reservation emits a `release` record with `occupied_ns` measured
from reservation through actual credit return, including asynchronous
cancellation drain.

A `release` record can precede the application `relay` outcome or follow it
after cancellation. Join by `(run, flow)` even when records arrive out of order.

= Worker metrics <worker-metrics>

== Reading a worker window <worker-window>

The `workers` object inside each `window` record lists `multishot` and `splice`
counts alongside an `issuers` entry per worker. Each entry reports `id`, active
`strategy`, `fallback`, any `setup_error` and slot occupancy (`capacity`,
`limit`, `reserved`, `running`). `limit` equals physical `capacity` until
shutdown, when it drops to zero. `reserved` includes handoff, setup and
cancellation drain. `running` counts submitted relays awaiting their last
completion.

Four fields are cumulative per worker. `delta` contains their changes since the
previous recording window, or `null` on the first window when no baseline
exists.

#table(
  columns: 2,
  table.header([Field], [Meaning]),
  [`data_cqes`],
  [Successful payload completions. One transfer can contribute several
    completions. Polls, controls, FIN and drain after failure do not contribute.
    Each successful multishot UDP receive contributes one completion, even for
    an empty datagram or a GRO frame containing several datagrams. Readiness
    reads contribute none.],

  [`carried_cqes`],
  [Subset already visible in the completion queue when the previous turn
    returned to Rust.],

  [`twice_cqes`], [Subset already visible two returns ago.],
  [`queue_wait_floor_ns`],
  [Sum of elapsed time from the earliest of those two confirmed observations to
    the start of the consuming turn. Waiting within that turn and work still
    pending in the kernel are invisible.],
)

Compare the carried fraction and wait floor per completion only for windows with
data. A busy worker can still keep up with arrivals. A growing floor shows
deferred processing of visible completions, while confirming CPU contention
requires separate evidence from process and cgroup readings.

`ready` records the peak task count in the Rust ready queue, and `delay_us`
records the peak wake-to-poll delay time in microseconds over the latest
publication interval. `stalled` counts relays with at least one blocked
direction, once per relay. Workers publish snapshots on natural returns roughly
every 20 ms under load, with a low-frequency refresh during active relays.
`sample_age_ms` indicates freshness. After two seconds, `ready`, `delay_us` and
`stalled` become `null` while cumulative counts remain available.

== Monitoring without sampling <prometheus>

When `proxy.metrics.enabled` is `true`, Prometheus exposes Stellio relay
capacity and worker pressure metrics even with traffic capture disabled. See
#link("../operations/#metrics")[Operations] to enable and scrape proxy metrics.

#table(
  columns: 2,
  table.header([Metric], [Meaning]),
  [`weiche_relay_capacity_rejected_total`],
  [Routed connections rejected for lack of worker relay capacity. Monitor it
    alongside `weiche_downstream_connections_rejected_total`.],

  [`weiche_relay_issuer_info`],
  [Gauge labeled by `worker`, `driver` and `fallback` showing each worker's
    active driver and fallback status.],

  [`weiche_relay_issuer_capacity`, `weiche_relay_issuer_limit`,
    `weiche_relay_issuer_reserved`, `weiche_relay_issuer_running`],
  [Per-worker relay slot gauges matching `workers.issuers`.],

  [`weiche_relay_issuer_sample_age_ms`, `weiche_relay_issuer_ready`,
    `weiche_relay_issuer_delay_us`, `weiche_relay_issuer_stalled`],
  [Per-worker snapshot freshness and instantaneous pressure gauges. Expired
    instantaneous values older than two seconds are omitted.],

  [`weiche_relay_issuer_data_cqes_total`,
    `weiche_relay_issuer_carried_cqes_total`,
    `weiche_relay_issuer_twice_cqes_total`,
    `weiche_relay_issuer_queue_wait_floor_ns_total`],
  [Per-worker cumulative completion-queue counters matching the four fields
    above.],
)

After the first capture opt-in in a proxy process, `/metrics` also exposes
capture health metrics. Exclude capture intervals with drops or storage errors
from concurrency measurements.

#table(
  columns: 2,
  table.header([Metric], [Meaning]),
  [`weiche_traffic_active`],
  [Gauge (`1` while a sampling interval is active, `0` otherwise).],

  [`weiche_traffic_events_written_total`], [Timing events accepted by storage.],

  [`weiche_traffic_events_dropped_total`],
  [Timing events lost to queue pressure or storage errors.],

  [`weiche_traffic_research_dropped_total`],
  [Relay and release observations lost to queue pressure or storage errors.],

  [`weiche_traffic_storage_errors_total`], [Failed capture storage operations.],
)
