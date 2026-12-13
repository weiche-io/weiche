# Downstream traffic timing

Capture is off by default. Use a proxy image built with the `weiche trace`
command. Merge these values into the release configuration to enable it.

```yaml
proxy:
  trafficTrace:
    enabled: true
    sampleEvery: 100
    segmentMiB: 16
    segments: 8
    existingClaim: ""
  metrics:
    enabled: true
```

The chart configures every managed gateway proxy. Changing the pod template
rolls the proxies. Export any temporary data before disabling capture or
changing these settings. Proxy metrics are optional.

Each downstream connection or UDP peer flow is selected independently with
probability `1 / sampleEvery`. Selection covers both directions until close.
Use `sampleEvery: 1` for short experiments that need real concurrency and
bursts. A 1% flow sample preserves individual timings but loses most
interactions between flows. A busy flow can dominate the retained window.

## Storage and export

The writer keeps up to `segments` files of at most `segmentMiB` MiB each,
including the active file. A 32-byte header starts each file. Each event
takes 32 bytes. The default 128 MiB budget holds roughly four million
events per pod. Retention time depends on event rate. Watch the counters
during capture and export before the oldest needed events rotate away.

The default disk-backed emptyDir survives a container restart and disappears
when the pod is removed. For longer retention set `existingClaim` to a
dedicated writable PVC in every gateway namespace. Provision it for UID
and group 65532 and concurrent access by all replicas, including rolling
updates. Each pod owns a directory under `/var/lib/weiche-traffic` named by
its UID. Archive or delete retired pod directories separately. The rotation
budget applies to each directory independently.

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

Outside Helm, a nonempty `WEICHE_TRAFFIC_DIR` opts the proxy into capture.
Reserve the directory for one writer. The writer prunes matching segment
names on rotation. `WEICHE_TRAFFIC_SAMPLE_EVERY` (1–4294967295),
`WEICHE_TRAFFIC_SEGMENT_MIB` (1–1024) and `WEICHE_TRAFFIC_SEGMENTS` (1–256)
use the chart defaults.

## Interpreting a window

Each JSON line contains a version (`v`), process ID token (`run`), Unix
start time in microseconds (`start_us`), monotonic offset in nanoseconds
(`t_ns`), connection identifier (`flow`), event number (`seq`), `protocol`,
`event`, `bytes` and `sample_every`. The token is generated at startup.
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
Monitor `weiche_traffic_events_written_total`,
`weiche_traffic_events_dropped_total` and
`weiche_traffic_storage_errors_total` on the proxy metrics endpoint. Rotation
is normal expiry and does not increment the drop counter. Exclude intervals
with drops from concurrency measurements.
