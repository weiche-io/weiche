#import "/page.typ": article
#import "/diagram.typ": (
  diagram, flow-arrow, group-box, node-card, palette, pod-stack, scene,
)
#import "meta.typ"

#show: article.with(meta)

#let dataplane-diagram = diagram(
  scene(width: 18, height: 10.6, {
    import "@preview/cetz:0.5.2"
    import cetz.draw: content, rect

    // --- Top strip: Hot-Reload Control Path (copper dashed) ---
    group-box(
      (0.3, 8.75),
      (17.7, 10.35),
      [Hot-Reload Path (Control Thread)],
      sub: [zero-restart TLS & route updates],
    )
    node-card(
      (0.55, 9.0),
      (4.6, 9.75),
      [`Snapshot Secret` (rmp)],
      role: "copper",
    )
    node-card(
      (5.4, 9.0),
      (10.0, 9.75),
      [watch task · decode IR & TLS],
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
      sub: [lock-free hot path],
    )

    // Worker 0 expanded
    group-box(
      (5.4, 2.55),
      (13.6, 7.35),
      [Worker 0],
      sub: [`compio` `io_uring` loop],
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
      isolated `compio` `io_uring` loops (`WEICHE_WORKERS`)])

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

Weiche ships as a single static Rust binary with two process roles: `controller`
reconciles Kubernetes Gateway API resources into per-Gateway snapshots, and
`proxy` serves traffic on an `io_uring` thread-per-core data plane.

= Control plane and per-Gateway isolation

The controller watches `GatewayClass`, `Gateway`, route resources (`HTTPRoute`,
`GRPCRoute`, `TLSRoute`, `TCPRoute`, `UDPRoute`), `BackendTLSPolicy`,
`ReferenceGrant`, `Service`, `EndpointSlice`, `Secret`, and `ConfigMap` through
in-memory reflectors.

For every accepted `Gateway`, the controller provisions an isolated runtime
stack in the Gateway's namespace:

- A proxy `Deployment` running `weiche proxy`.
- A `Service` exposing the Gateway's listener ports.
- A dedicated `ServiceAccount`, `Role`, and `RoleBinding` granting read access
  only to that Gateway's snapshot `Secret`.
- A compressed `Secret` carrying the compiled `GatewaySnapshot` IR.

= Snapshot wire protocol

The controller compiles validated routes, listener certificates, backend TLS
verifiers, and resolved endpoints into a `GatewaySnapshot`, serializes it with
MessagePack, and writes the compressed payload into the Gateway's snapshot
`Secret`.

Inside each proxy pod, a watch task observes updates to that `Secret`, decodes
the new snapshot, and publishes an immutable `Arc<PublishedSnapshot>` over an
internal watch channel. Workers pick up new routes and TLS certificates in place
without restarting pods or dropping idle listeners.

= Thread-per-core `io_uring` data plane

#dataplane-diagram

The default number of data-plane workers is the available CPU parallelism minus
one, with a minimum of one. `WEICHE_WORKERS` overrides that count. The logging
thread and optional Prometheus listener share the last logical CPU in the
proxy's allowed mask. Data-plane workers are pinned in round-robin order. They
use the full mask when the worker count equals or exceeds the number of allowed
CPUs, and leave the last CPU for logs and metrics when there is room. Each
worker runs a thread-local `compio` `io_uring` runtime and keeps its own:

- Dual-stack `SO_REUSEPORT` TCP and UDP listener sockets.
- Immutable view of the active routing table and TLS configurations.
- Upstream connection pool (HTTP/1.1, HTTP/2, backend TLS with CA and SAN
  verification) and per-route retry state for L7 traffic, alongside direct L4
  stream and UDP datagram relays.

== HTTP/3 and cBPF Connection ID steering

When HTTP/3 is enabled on an HTTPS listener, each worker binds a `SO_REUSEPORT`
UDP socket and attaches a Linux `SO_ATTACH_REUSEPORT_CBPF` filter. The filter
inspects the QUIC Connection ID (or UDP flow hash for initial packets) so every
datagram belonging to a QUIC connection lands on the same worker's `Endpoint`,
preserving connection locality even across client NAT rebinding.
