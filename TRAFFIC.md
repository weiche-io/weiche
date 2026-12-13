# Downstream traffic timing

Capture is off by default. Set the following annotations on the Gateway
itself. Only the first annotation is required. The other three show the
defaults.

```yaml
metadata:
  annotations:
    weiche.io/traffic-trace: "true"
    weiche.io/traffic-trace-sample-every: "100"
    weiche.io/traffic-trace-segment-mib: "16"
    weiche.io/traffic-trace-segments: "8"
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
warning. They do not stop forwarding. Valid ranges are 1–4294967295 for
`sample-every`, 1–1024 for `segment-mib` and 1–256 for `segments`.

Each new downstream connection or UDP peer flow has probability
`1 / sample-every` of being selected. A 1% sample preserves individual
timings but misses most interactions between flows. Use 1 to measure
concurrency and bursts. Changing the policy ends the previous interval,
including ongoing flows. Existing connections keep forwarding and stay
outside the next interval. Identical settings leave the interval intact.

## Storage and export

The writer keeps up to `segments` files of at most `segment-mib` MiB each,
including the active file. A 32-byte header starts each file. Each event
takes 32 bytes. The default 128 MiB budget holds roughly four million
events per replica. Reducing the budget can immediately prune older or
oversized files. Retention time depends on event rate.

Stopping capture drains the queue and leaves the files available for
export. By default the proxy writes to `/var/lib/weiche-traffic` in its
writable container layer. Export before a container restart or pod
replacement. With a read-only root filesystem, mount a dedicated writable
directory for UID 65532. Operators can override the path through
`WEICHE_TRAFFIC_DIR`. Use a separate directory per replica. Gateway
annotations cannot choose file paths or attach volumes.

Export a live proxy's retained window to a local file. Repeat for each pod.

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
  PROXY header processing. ClientHello bytes are counted once.
- `http` counts socket I/O including headers. `https` counts ciphertext
  including the handshake. HTTP/2 streams share a connection.
- `udp` preserves datagram lengths including zero. A flow ends at idle
  expiry, routing withdrawal or teardown.
- `h3` records request and response header markers and DATA lengths across
  a session. These events omit QUIC packet sizes and stream identifiers.

Timestamps describe when the proxy observed I/O. Buffering and scheduling
affect chunk sizes and gaps. The trace omits addresses, hostnames, paths,
header values and payloads. Restrict access to the files and exports because
sizes and timings can still reveal activity patterns.

Compio workers enqueue events into a bounded queue. The background thread
batches writes and retries after storage errors. Capture is best effort.
After the first opt-in, `weiche_traffic_active` indicates whether the proxy
is sampling. Monitor `weiche_traffic_events_written_total`,
`weiche_traffic_events_dropped_total` and
`weiche_traffic_storage_errors_total` on the proxy metrics endpoint. Rotation
is normal expiry and does not increment the drop counter. Exclude intervals
with drops from concurrency measurements.
