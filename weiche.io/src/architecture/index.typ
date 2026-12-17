#import "/page.typ": article
#import "/diagram.typ": (
  diagram, flow-arrow, group-box, node-card, palette, pod-stack, scene,
)
#import "meta.typ"

#show: article.with(meta)

#let dataplane-diagram = diagram(
  "Each worker binds TCP and UDP sockets, receives updated routes from the local compiler and forwards traffic through its own connection pool or relay.",
  scene(width: 18, height: 10.6, {
    import "@preview/cetz:0.5.2"
    import cetz.draw: content, rect

    // each pod compiles its own configuration.
    group-box(
      (0.3, 8.75),
      (17.7, 10.35),
      [Proxy configuration],
      sub: [local to each pod],
    )
    node-card(
      (0.55, 9.0),
      (4.6, 9.75),
      [Kubernetes watches],
      role: "copper",
    )
    node-card(
      (5.4, 9.0),
      (10.0, 9.75),
      [Compile this Gateway],
      role: "panel",
    )
    node-card(
      (10.8, 9.0),
      (17.45, 9.75),
      [`config::channel` · `watch`],
      sub: [`Arc<PublishedSnapshot>`],
      role: "panel",
    )

    flow-arrow((4.6, 9.375), (5.4, 9.375), kind: "control")
    flow-arrow((10.0, 9.375), (10.8, 9.375), kind: "control")

    // --- Left column: Kernel SO_REUSEPORT Sockets ---
    group-box((0.3, 0.4), (4.35, 8.2), [Kernel Sockets], sub: [dual-stack])
    node-card(
      (0.55, 4.75),
      (4.1, 7.35),
      [`TCP · SO_REUSEPORT`],
      sub: [HTTP/1.1 · HTTP/2 \ HTTPS (SNI) \ TLS · L4 TCP],
      align-left: true,
    )
    node-card(
      (0.55, 0.75),
      (4.1, 4.2),
      [`UDP · SO_REUSEPORT`],
      sub: [HTTP/3 (QUIC v1) \ L4 `UDPRoute` \ \ #text(
          fill: palette.accent,
          weight: "semibold",
        )[cBPF CID steering]],
      align-left: true,
    )

    // --- Center: Worker 0 (expanded) + Worker 1..N-1 (folded) ---
    group-box(
      (5.15, 0.4),
      (13.85, 8.2),
      [Thread-per-Core Workers],
      sub: [worker-local routes and pools],
    )

    // Worker 0 expanded
    group-box(
      (5.4, 2.55),
      (13.6, 7.35),
      [Worker 0],
      sub: [Stellio `io_uring` loop],
      tone: "accent",
    )

    // L7 HTTP path (top row inside Worker 0)
    node-card((5.65, 5.15), (7.8, 6.5), [L7 Listeners], sub: [H1 · H2 · H3])
    node-card((8.25, 5.15), (10.7, 6.5), [HTTP Router], sub: [filters ·
      retries])
    node-card((11.15, 5.15), (13.35, 6.5), [Local Pool], sub: [H1/H2 · TLS/SAN])
    flow-arrow((7.8, 5.82), (8.25, 5.82), kind: "data")
    flow-arrow((10.7, 5.82), (11.15, 5.82), kind: "data")

    // L4 Stream / UDP path (bottom row inside Worker 0)
    node-card((5.65, 2.9), (7.8, 4.25), [L4 Listeners], sub: [TLS · TCP · UDP])
    node-card((8.25, 2.9), (13.35, 4.25), [L4 Stream & UDP Relay], sub: [SNI
      passthrough · TCP proxy · UDP flow map])
    flow-arrow((7.8, 3.58), (8.25, 3.58), kind: "data")

    // Folded Worker 1 .. N-1 stack
    pod-stack((5.4, 0.7), (13.46, 1.95), [Worker 1 … N-1], sub: [identical
      isolated Stellio `io_uring` loops (`WEICHE_WORKERS`)])

    // --- Right column: Upstreams (all 3 connected) ---
    group-box((14.65, 0.4), (17.7, 8.2), [Upstreams])
    node-card((14.9, 5.15), (17.45, 7.05), [HTTP / gRPC], sub: [H1 · h2c \ HTTPS
      · WS])
    node-card((14.9, 2.95), (17.45, 4.65), [L4 TCP / TLS], sub: [passthrough \
      raw TCP])
    node-card((14.9, 0.8), (17.45, 2.45), [L4 UDP], sub: [datagrams \ reply
      map])

    // --- Kernel SO_REUSEPORT fan-out: BOTH TCP and UDP reach Worker 0 AND Worker 1..N-1 ---
    // TCP -> Worker 0 (L7 + L4) and Worker 1..N-1
    flow-arrow((4.1, 6.05), (5.65, 6.05), kind: "data")
    flow-arrow(
      (4.1, 5.45),
      (4.65, 5.45),
      (4.65, 3.85),
      (5.65, 3.85),
      kind: "data",
    )
    flow-arrow((4.1, 5.1), (4.5, 5.1), (4.5, 1.55), (5.4, 1.55), kind: "ref")

    // UDP -> Worker 0 (H3 + L4 UDP) and Worker 1..N-1
    flow-arrow(
      (4.1, 3.3),
      (4.82, 3.3),
      (4.82, 5.55),
      (5.65, 5.55),
      kind: "data",
    )
    flow-arrow((4.1, 3.3), (5.65, 3.3), kind: "data")
    flow-arrow((4.1, 1.25), (5.4, 1.25), kind: "ref")

    // --- Hot-reload watch arrow: config::channel directly into Worker 0 HTTP Router ---
    flow-arrow(
      (12.4, 9.0),
      (12.4, 8.45),
      (9.5, 8.45),
      (9.5, 6.5),
      kind: "control",
      label: [watch],
      label-pos: (10.95, 8.6),
    )

    // --- Workers -> All 3 Upstreams ---
    flow-arrow((13.35, 5.82), (14.9, 6.1), kind: "data")
    flow-arrow((13.35, 3.8), (14.9, 3.8), kind: "data")
    flow-arrow(
      (13.35, 3.3),
      (14.2, 3.3),
      (14.2, 1.65),
      (14.9, 1.65),
      kind: "data",
    )
  }),
)

One Rust binary runs in two roles. The controller manages Kubernetes objects and
reports status. Each proxy pod watches Kubernetes independently and builds the
routing table for one Gateway.

= From class to workload <control-plane>

Controller replicas keep local caches. The holder of the release's `Lease`
writes status and reconciles workloads. It follows every live `GatewayClass`
with `controllerName: weiche.io/gateway-controller` and no `parametersRef`.
Classes share the same installation settings.

For an eligible Gateway, the controller creates a `Deployment`,
`ServiceAccount`, `Role`, `RoleBinding` and reporting `ConfigMap` in its
namespace. A `Service` exposes supported listener ports. Each object takes the
Gateway's name and carries its owner reference. The Service selects pods by
`weiche.io/gateway-uid`. A same-name object with another owner blocks
provisioning.

An eligible Gateway with no usable listeners keeps its Deployment at zero
replicas. For example, a Gateway whose only HTTPS listener lacks its certificate
can keep its Service address. Once that listener becomes valid, the controller
restores `proxy.replicas`. A valid listener can run with no attached routes.

= Configuration inside a proxy <configuration>

The controller reads installation settings from a Helm-managed ConfigMap. It
places each proxy's startup settings in the pod template annotation
`weiche.io/proxy-config`. The Downward API mounts that annotation at
`/etc/weiche/proxy.json` and the pod UID at `/etc/weiche/pod-uid`.

The proxy watches its Gateway by namespace and name and checks its UID. A
replacement Gateway with the same name cannot inherit the old pod's listeners.
Both process roles also watch classes, routes, namespaces, grants, policies,
Services, EndpointSlices, ConfigMaps and TLS Secrets. See the #link(
  "../security/#permissions",
)[RBAC model] for the scope of these reads.

The controller and proxy run the same compiler against their respective caches.
The proxy resolves listener certificates, backend trust and ready endpoints into
an in-memory `GatewaySnapshot`. A changed snapshot gets a local revision and
reaches every worker through a watch channel. Route and endpoint changes take
effect without a pod rollout. New TLS handshakes use the updated certificate.

= Readiness and status <readiness>

+ Each worker reports its local revision and bound TCP and UDP sockets.
+ When every worker matches the desired revision and socket set, the proxy
  writes the revision to `/run/weiche/ready`. The kubelet runs `weiche ready` to
  read it. During a reload the pod can keep its previous acknowledgement while
  every worker still has bound sockets.
+ The proxy records a listener digest under its pod UID in the Gateway's
  ConfigMap. This digest covers listener bindings, hostnames and certificates.
  Route rules and backend endpoints can change independently.
+ The controller marks an accepted Gateway `Programmed` once the Service has an
  address and at least one ready, non-terminating EndpointSlice member reports
  the expected listener digest.

Use #link("../operations/#diagnose")[route status and a request] to check a
specific backend. Local revision numbers are meaningful only within a single
proxy process.

= Thread-per-core `io_uring` data plane <workers>

#dataplane-diagram

The default number of data-plane workers is the available CPU parallelism minus
one, with a minimum of one. `WEICHE_WORKERS` overrides that count. The logging
thread, optional Prometheus listener and optional traffic capture writer share
the last logical CPU in the proxy's allowed mask. Data-plane workers are pinned
in round-robin order. They use the full mask when the worker count equals or
exceeds the number of allowed CPUs, and leave the last CPU for background tasks
when there is room. Each worker runs a thread-local Stellio `io_uring` runtime
and owns these resources.

- Dual-stack `SO_REUSEPORT` TCP and UDP listener sockets.
- Immutable view of the active routing table and TLS configurations.
- Upstream connection pool (HTTP/1.1, HTTP/2, backend TLS with CA and SAN
  verification) and per-route retry state for L7 traffic, alongside direct L4
  stream and UDP datagram relays.

== Stellio relay drivers and buffer pools <relay-drivers>

Each worker selects a resident relay ring at startup. Worker indices modulo four
select multishot (`bpf-multishot-drained`) at `0` and `2`, BPF splice
(`bpf-splice-64k`) at `1` and Rust splice (`splice-4k`) at `3`. A single worker
attempts multishot. Failed setup falls back to Rust splice. Active drivers,
fallback status and setup errors appear in #link(
  "../traffic/#worker-metrics",
)[worker metrics].

Each direction on the multishot driver starts with a private 4 KiB direct
buffer. After draining a full read, it can borrow a group of eight 16 KiB
buffers until retirement. The worker reserves two groups per eight relay slots,
rounding up, and directions without a group keep their direct buffer. At 1024
slots this maps 41 MiB for TCP payloads and descriptors across 256 groups, while
resident memory depends on use.

Each raw UDP or HTTP/3 listener on each worker keeps a separate pool of sixteen
64 KiB payload buffers. HTTP/3 preserves the GRO stride, destination IP and ECN
for Quinn, while raw UDP leaves GRO disabled. Both listeners fall back to
readiness when buffer registration fails or the kernel rejects multishot
`recvmsg`. Connected upstream UDP sockets use readiness and a single reply
buffer per peer.

A routed TCP or TLS passthrough connection holds a global admission permit
through physical release. After route selection, the accepting worker first
tries to reserve a local relay slot. If that fails, a remote worker needs both a
free inbox entry and a relay permit before connecting upstream. When no worker
can take the connection, `weiche_relay_capacity_rejected_total` increases.
Existing relays remain on their owning worker through both half-closes. See
#link("../traffic/#relay")[relay lifecycle] to inspect reservations, handoffs
and backpressure.

== HTTP/3 and cBPF Connection ID steering <steering>

With HTTP/3 enabled, each worker owns a UDP socket in a shared `SO_REUSEPORT`
group. With multiple workers Weiche tries to attach a single
`SO_ATTACH_REUSEPORT_CBPF` filter to the group. Linux selects a worker for a new
connection using the UDP flow hash. The server encodes the worker index in its
connection IDs so the filter can steer later packets to that worker, even after
the client changes address. If attachment fails, Weiche logs a warning and
continues with kernel socket selection.
