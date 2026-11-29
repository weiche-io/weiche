#import "/page.typ": page
#import "/meta.typ": site
#import "/diagram.typ": deploy-card, diagram, flow-arrow, group-box, namespace-box, node-card, palette, pill-node, route-group, scene, svc-pods, t-sub
#show: page.with(
  title: site.name + " — An experimental Kubernetes gateway, built in Rust",
  main-class: "landing",
)

#let topology-diagram = diagram(
  caption: [
    Each accepted Gateway owns an isolated Service and proxy Deployment
    (`weiche proxy` Pods). Declarative Route resources (dashed) match incoming
    HTTP, gRPC, TLS, TCP, and UDP traffic, and the proxy forwards directly to
    backend Pod IPs discovered via each Service's `EndpointSlice`. See
    #html.a(href: "architecture/")[Architecture] for the control plane and
    io_uring data plane details.
  ],
  scene(width: 18, height: 11.4, {
    import "@preview/cetz:0.5.2"
    import cetz.draw: content

    // Column headers
    for (x, lbl) in (
      (1.15, [Clients]),
      (4.85, [Gateway (1 : 1 Deployment)]),
      (9.95, [Route Rules]),
      (15.1, [Backends (Service → direct to Pods)]),
    ) {
      content((x, 11.0), text(size: t-sub, weight: "semibold", fill: palette.muted, lbl))
    }

    // --- Namespace: edge-gateways (platform-managed Gateways) ---
    namespace-box((2.35, 0.35), (7.35, 10.6), "edge-gateways")

    // Gateway: public
    group-box((2.58, 5.95), (7.12, 9.85), [`Gateway`: public], sub: [HTTPS / H3 :443], tone: "accent")
    node-card((2.8, 6.28), (4.55, 8.95), [`Service`], sub: [`svc/public`])
    deploy-card((4.95, 6.28), (6.9, 8.95), "deploy/public")
    flow-arrow((4.55, 7.62), (4.95, 7.62), kind: "data")

    // Gateway: edge-l4
    group-box((2.58, 0.6), (7.12, 5.5), [`Gateway`: edge-l4], sub: [TLS · TCP · UDP], tone: "accent")
    node-card((2.8, 0.9), (4.55, 4.65), [`Service`], sub: [`svc/edge-l4`])
    deploy-card((4.95, 0.9), (6.9, 4.65), "deploy/edge-l4")
    flow-arrow((4.55, 2.78), (4.95, 2.78), kind: "data")

    // Clients -> Gateways
    pill-node((0.3, 8.0), (1.95, 8.7), [HTTPS / H3])
    pill-node((0.3, 6.65), (1.95, 7.35), [gRPC])
    flow-arrow((1.95, 8.35), (2.8, 8.35), kind: "data")
    flow-arrow((1.95, 7.0), (2.8, 7.0), kind: "data")

    pill-node((0.3, 3.85), (1.95, 4.55), [TLS (SNI)])
    pill-node((0.3, 2.42), (1.95, 3.12), [TCP])
    pill-node((0.3, 1.0), (1.95, 1.7), [UDP])
    for y in (4.2, 2.77, 1.35) {
      flow-arrow((1.95, y), (2.8, y), kind: "data")
    }

    // --- Namespace: apps (L7 Routes -> direct to Pods inside Service boundary) ---
    namespace-box((7.8, 5.95), (17.7, 10.6), "apps")

    route-group((8.05, 7.58), (11.85, 9.95), [`HTTPRoute`])
    node-card((8.25, 8.8), (11.65, 9.52), [`app.example.com/web`])
    node-card((8.25, 7.78), (11.65, 8.5), [`app.example.com/api`])

    route-group((8.05, 6.18), (11.85, 7.4), [`GRPCRoute`])
    node-card((8.25, 6.35), (11.65, 7.05), [`/orders.Service`])

    // deploy/public -> match rules
    flow-arrow((6.9, 8.55), (7.58, 8.55), (7.58, 9.16), (8.25, 9.16), kind: "data")
    flow-arrow((6.9, 8.14), (8.25, 8.14), kind: "data")
    flow-arrow((6.9, 6.7), (8.25, 6.7), kind: "data")

    // Dashed Service boundaries with direct Pod targets inside
    svc-pods((12.9, 8.7), (17.45, 9.65), [`web:8080`], [Web], count: 2)
    svc-pods((12.9, 7.66), (17.45, 8.61), [`api:8080`], [API], count: 2)
    svc-pods((12.9, 6.22), (17.45, 7.17), [`orders:9090`], [gRPC], count: 2)

    flow-arrow((11.65, 9.16), (12.35, 9.16), (12.35, 9.0), (13.58, 9.0), kind: "data")
    flow-arrow((11.65, 8.14), (12.35, 8.14), (12.35, 7.96), (13.58, 7.96), kind: "data")
    flow-arrow((11.65, 6.7), (12.35, 6.7), (12.35, 6.52), (13.58, 6.52), kind: "data")

    // --- Namespace: data (L4 Routes -> direct to Pods inside Service boundary) ---
    namespace-box((7.8, 0.35), (17.7, 5.5), "data")

    route-group((8.05, 3.65), (11.85, 4.88), [`TLSRoute`])
    node-card((8.25, 3.82), (11.65, 4.52), [`SNI: vault.internal`])

    route-group((8.05, 2.15), (11.85, 3.38), [`TCPRoute`])
    node-card((8.25, 2.32), (11.65, 3.02), [`TCP :5432`])

    route-group((8.05, 0.65), (11.85, 1.88), [`UDPRoute`])
    node-card((8.25, 0.82), (11.65, 1.52), [`UDP :53`])

    svc-pods((12.9, 3.7), (17.45, 4.65), [`vault:8200`], [Vault], count: 2)
    svc-pods((12.9, 2.2), (17.45, 3.15), [`pg:5432`], [DB], count: 2)
    svc-pods((12.9, 0.7), (17.45, 1.65), [`dns:53`], [DNS], count: 2)

    for (y-rule, y-pod) in ((4.17, 4.0), (2.67, 2.5), (1.17, 1.0)) {
      flow-arrow((6.9, y-rule), (8.25, y-rule), kind: "data")
      flow-arrow((11.65, y-rule), (12.35, y-rule), (12.35, y-pod), (13.58, y-pod), kind: "data")
    }
  }),
)

#html.header(class: "hero wrap", {
  html.h1(id: "title")[#site.name]
  html.p(class: "lede")[An experimental Kubernetes gateway built in Rust with
    io_uring.]
  html.nav(class: "actions", aria-label: "Project resources", {
    html.a(class: "button primary", href: "guide/")[Get started]
    html.a(class: "button secondary", href: site.repository)[View source]
  })
})

#html.section(class: "wrap features", aria-labelledby: "features", {
  html.h2(id: "features")[Highlights]
  html.ul(class: "feature-list", {
    for (name, detail) in (
      (
        "Thread-per-core io_uring data plane",
        "Each worker owns a thread-local compio io_uring loop on SO_REUSEPORT sockets. Routing tables and upstream connection pools stay worker-local, keeping the hot path free of cross-thread locks.",
      ),
      (
        "HTTP/1.1, HTTP/2, HTTP/3 and L4",
        "Terminates HTTPS with SNI listener isolation, serves opt-in HTTP/3 over QUIC with cBPF worker steering, and forwards gRPC, WebSocket, TLS passthrough, TCP and UDP traffic.",
      ),
      (
        "Simple by design",
        "Built for clusters that want a gateway without an enterprise proxy stack: one static Rust binary, isolated per-Gateway proxies, live TLS reloads and plain Gateway API resources.",
      ),
    ) {
      html.li({
        html.h3(name)
        html.p(detail)
      })
    }
  })
})

#html.section(class: "wrap", aria-labelledby: "topology", {
  html.h2(id: "topology")[How it fits together]
  topology-diagram
})

#html.section(class: "wrap routes", aria-labelledby: "routes", {
  html.h2(id: "routes")[Gateway API resources]
  html.ul(class: "route-list", {
    for (name, detail, doc) in (
      (
        "HTTPRoute",
        "Match by hostname, path, method, headers and query params; apply redirects, rewrites, CORS, timeouts and WebSocket or h2c upstreams.",
        "httproute",
      ),
      (
        "GRPCRoute",
        "Route gRPC traffic by service, method and headers to weighted HTTP/2 backends.",
        "grpcroute",
      ),
      (
        "TLSRoute",
        "Forward TLS sessions directly to weighted TCP backends using SNI passthrough.",
        "tlsroute",
      ),
      (
        "TCPRoute",
        "Forward raw TCP connections to weighted Kubernetes Service endpoints.",
        "tcproute",
      ),
      (
        "UDPRoute",
        "Relay UDP datagrams to weighted backends while tracking per-client replies.",
        "udproute",
      ),
      (
        "BackendTLSPolicy",
        "Verify upstream TLS certificates against a ConfigMap CA bundle or system trust roots.",
        "backendtlspolicy",
      ),
    ) {
      html.li({
        html.h3(html.a(
          href: "https://gateway-api.sigs.k8s.io/reference/api-types/"
            + doc
            + "/",
          name,
        ))
        html.p(detail)
      })
    }
  })
})
