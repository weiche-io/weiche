#import "/page.typ": page
#import "/meta.typ": site
#import "/diagram.typ": (
  deploy-card, diagram, flow-arrow, group-box, namespace-box, node-card,
  palette, pill-node, route-group, scene, svc-pods, t-sub,
)
#show: page.with(
  title: site.name + " — Kubernetes Gateway API in Rust",
)

#let topology-diagram = diagram(
  "The public Gateway routes HTTP and gRPC to application pods. The edge-l4 Gateway forwards TLS, TCP and UDP to data services.",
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
      content((x, 11.0), text(
        size: t-sub,
        weight: "semibold",
        fill: palette.muted,
        lbl,
      ))
    }

    // --- Namespace: edge-gateways (platform-managed Gateways) ---
    namespace-box((2.35, 0.35), (7.35, 10.6), "edge-gateways")

    // Gateway: public
    group-box(
      (2.58, 5.95),
      (7.12, 9.85),
      [`Gateway`: public],
      sub: [HTTPS / H3 :443],
      tone: "accent",
    )
    node-card((2.8, 6.28), (4.55, 8.95), [`Service`], sub: [`svc/public`])
    deploy-card((4.95, 6.28), (6.9, 8.95), "deploy/public")
    flow-arrow((4.55, 7.62), (4.95, 7.62), kind: "data")

    // Gateway: edge-l4
    group-box(
      (2.58, 0.6),
      (7.12, 5.5),
      [`Gateway`: edge-l4],
      sub: [TLS · TCP · UDP],
      tone: "accent",
    )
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
    flow-arrow(
      (6.9, 8.55),
      (7.58, 8.55),
      (7.58, 9.16),
      (8.25, 9.16),
      kind: "data",
    )
    flow-arrow((6.9, 8.14), (8.25, 8.14), kind: "data")
    flow-arrow((6.9, 6.7), (8.25, 6.7), kind: "data")

    // Dashed Service boundaries with direct Pod targets inside
    svc-pods((12.9, 8.7), (17.45, 9.65), [`web:8080`], [Web], count: 2)
    svc-pods((12.9, 7.66), (17.45, 8.61), [`api:8080`], [API], count: 2)
    svc-pods((12.9, 6.22), (17.45, 7.17), [`orders:9090`], [gRPC], count: 2)

    flow-arrow(
      (11.65, 9.16),
      (12.35, 9.16),
      (12.35, 9.0),
      (13.58, 9.0),
      kind: "data",
    )
    flow-arrow(
      (11.65, 8.14),
      (12.35, 8.14),
      (12.35, 7.96),
      (13.58, 7.96),
      kind: "data",
    )
    flow-arrow(
      (11.65, 6.7),
      (12.35, 6.7),
      (12.35, 6.52),
      (13.58, 6.52),
      kind: "data",
    )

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
      flow-arrow(
        (11.65, y-rule),
        (12.35, y-rule),
        (12.35, y-pod),
        (13.58, y-pod),
        kind: "data",
      )
    }
  }),
)

#html.header(id: "overview", class: "hero", {
  html.small[Kubernetes Gateway API]
  html.h1(id: "title")[One proxy per#html.br()Gateway#html.span[.]]
  html.p[Weiche routes HTTP, gRPC, TLS, TCP and UDP directly to your pods
    through a Rust data plane built on Linux io_uring.]
  html.nav(aria-label: "Project resources", {
    html.a(class: "primary", href: "guide/")[Get started]
    html.a(href: "architecture/")[How it works]
  })
  html.img(src: "gateway.svg", width: 600, height: 440, alt: "")
})

#html.section(aria-labelledby: "topology", {
  html.small[Traffic flow]
  html.h2(id: "topology")[From client to pod]
  html.p[One controller manages both Gateways in `edge-gateways`. The
    application and data teams attach routes from their own namespaces.]
  topology-diagram
})

#html.section(aria-labelledby: "routes", {
  html.small[Protocols]
  html.h2(id: "routes")[Choose a route]
  html.ul({
    for (name, detail, anchor) in (
      (
        "HTTPRoute",
        "Match requests, rewrite paths and split traffic. Set timeouts and retries for individual rules.",
        "http",
      ),
      (
        "GRPCRoute",
        "Match gRPC services, methods and headers, then forward calls over HTTP/2.",
        "grpc",
      ),
      (
        "TLSRoute",
        "Select a backend by SNI and pass the encrypted connection through to it.",
        "tls",
      ),
      (
        "TCPRoute and UDPRoute",
        "Forward raw streams or datagrams to weighted Service backends.",
        "l4",
      ),
    ) {
      html.li({
        html.h3(html.a(href: "routing/#" + anchor, name))
        html.p(detail)
      })
    }
  })
  html.p[For HTTPS termination and optional HTTP/3, configure the #link(
      "routing/#listeners",
    )[Gateway listeners]. To verify upstream certificates against DNS names or
    URI identities, attach a #link("routing/#backend-tls")[BackendTLSPolicy] to
    the Service.]
})

#html.section(aria-labelledby: "benchmarks", {
  html.small[Benchmarks]
  html.h2(id: "benchmarks")[HTTP/2 throughput and latency]
  html.p[Each proxy had two CPUs and 1 GiB of memory. We ran `h2load` with 32
    HTTP/2 connections. The horizontal axis shows the maximum number of requests
    in flight per connection.]
  for (src, alt) in (
    (
      "benchmark-throughput.svg",
      "At 16 streams per connection, Weiche handled 101,900 requests per second with HTTP/1.1 upstreams and 96,000 with h2c.",
    ),
    (
      "benchmark-p99.svg",
      "At 16 streams per connection, Weiche's P99 latency was 7.8 ms with HTTP/1.1 upstreams and 8.8 ms with h2c.",
    ),
  ) {
    html.figure(html.a(href: src, html.img(
      src: src,
      alt: alt,
      width: 1120,
      height: 560,
      loading: "lazy",
      decoding: "async",
    )))
  }
  html.p[Points show medians across groups where all four gateways passed every
    trial. Error bars span the 16th to 84th percentiles. P99 latency excludes
    the TLS handshake. #link(
      site.repository + "/blob/0.6.2/bench/method.md",
    )[Benchmark method]]
})

#html.section(aria-labelledby: "operate", {
  html.small[Operations]
  html.h2(id: "operate")[Run Weiche on your cluster]
  html.ul(class: "resources", {
    html.li[Choose #link("reference/#addresses")[Service addresses] and review
      #link("security/#permissions")[controller permissions].]
    html.li[#link("operations/#diagnose")[Diagnose failed requests], #link(
        "operations/#metrics",
      )[monitor metrics in Prometheus] and #link("traffic/")[capture downstream
        traffic].]
  })
})
