#import "/page.typ": article
#import "meta.typ"

#show: article.with(meta)

= Attach routes across namespaces <attachment>

A Gateway chooses a class with `spec.gatewayClassName`. Its namespace must be in
the installation's #link("../reference/#scope")[provisioning scope]. A route can
live alongside its backend in a different namespace. Two independent decisions
determine whether traffic reaches that backend.

+ The route names the Gateway in `parentRefs`. Set `namespace` for a remote
  Gateway. If you specify both `sectionName` and `port`, the listener must match
  both. Its `allowedRoutes` must admit the route kind and namespace. The default
  admits the same namespace. Use `from: Selector` to match namespace labels or
  `from: All` to allow every namespace.
+ A backend in another namespace needs a `ReferenceGrant` there. For example,
  this grant lets HTTPRoutes in `apps` use the `orders` Service in `data`. The
  route's backend reference must include `namespace: data` and the Service port
  number.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: ReferenceGrant
metadata:
  name: allow-orders
  namespace: data
spec:
  from:
    - group: gateway.networking.k8s.io
      kind: HTTPRoute
      namespace: apps
  to:
    - group: ""
      kind: Service
      name: orders
```

Check `Accepted` for attachment and `ResolvedRefs` for backend resolution under
the route's `status.parents`.

= Listeners and protocols <listeners>

A `Gateway` declares one or more listeners. Weiche accepts five listener
protocols and maps each to the corresponding Gateway API route kinds:

#table(
  columns: 4,
  table.header([Protocol], [TLS mode], [Hostname], [Supported route kinds]),
  [`HTTP`], [None], [Optional], [`HTTPRoute`, `GRPCRoute`],
  [`HTTPS`],
  [`Terminate` (one `kubernetes.io/tls` `Secret`)],
  [Optional],
  [`HTTPRoute`, `GRPCRoute`],

  [`TLS`], [`Passthrough`], [Optional], [`TLSRoute`],
  [`TCP`], [None], [Must be empty], [`TCPRoute`],
  [`UDP`], [None], [Must be empty], [`UDPRoute`],
)

Multiple `HTTP`, `HTTPS`, or `TLS` passthrough listeners can share the same port
as long as they use the same protocol and distinct hostnames. Raw `TCP` and
`UDP` listeners cannot share a port with another listener of the same transport.

== HTTPS termination and SNI isolation <https>

The HTTP and gRPC examples below use this Gateway. Create the `example-com` TLS
Secret in `edge-gateways` with a certificate covering both `api.example.com` and
`grpc.example.com`.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: public
  namespace: edge-gateways
spec:
  gatewayClassName: weiche
  listeners:
    - name: https
      protocol: HTTPS
      port: 443
      hostname: "*.example.com"
      tls:
        mode: Terminate
        certificateRefs:
          - name: example-com
      allowedRoutes:
        namespaces:
          from: Selector
          selector:
            matchLabels:
              kubernetes.io/metadata.name: apps
```

Terminating `HTTPS` listeners negotiate HTTP/2 (`h2`) and HTTP/1.1 (`http/1.1`)
over TLS. Each listener references a single core `kubernetes.io/tls` `Secret`
(`tls.crt` and `tls.key`). Cross-namespace `Secret` references require a
`ReferenceGrant` in the `Secret` namespace.

When multiple `HTTPS` listeners share a port, the TLS handshake selects the
listener by SNI (preferring an exact hostname, then the longest wildcard suffix,
then an unrestricted listener). On an established connection, if a request's
`:authority` or `Host` header maps to a different listener, Weiche responds with
HTTP `421 Misdirected Request` so the client opens a fresh connection for that
hostname. Two hostnames covered by the same wildcard listener can share a
connection. Requests whose authority matches no listener receive HTTP `404`.

== Opt-in HTTP/3 <http3>

Enabling `proxy.http3.enabled: true` in Helm binds a QUIC v1 (`h3`) UDP listener
alongside every terminating `HTTPS` listener and adds matching UDP ports to the
provisioned Gateway `Service`. Weiche automatically advertises HTTP/3 via the
`Alt-Svc` response header on HTTPS responses (using `proxy.http3.advertisedPort`
when the external UDP port differs from the listener port).

If a `Gateway` also defines an explicit `UDP` listener on the same port as an
`HTTPS` listener, the explicit `UDP` listener takes precedence over HTTP/3 on
that port.

= Optional PROXY protocol <proxy-protocol>

When a trusted load balancer sends PROXY v1 or v2, set the following annotation
on the Gateway itself. First restrict access to #link(
  "../security/#trust",
)[trusted peers] on every TCP listener. Any peer that can reach an annotated
Gateway can supply a source address.

```yaml
metadata:
  annotations:
    weiche.io/proxy-protocol: "true"
```

The setting applies to new HTTP, HTTPS, TLS passthrough and raw TCP connections.
Weiche consumes the header before processing the application stream. For HTTP, a
TCP4 or TCP6 source becomes `client_addr` in the #link(
  "../reference/#logs",
)[access log]. Weiche appends the effective client IP to the upstream
`X-Forwarded-For` chain. Direct connections without a header keep their socket
peer and application bytes. The same peer address is used for v1 `UNKNOWN` and
v2 `LOCAL`.

After a complete signature, a malformed or timed-out header closes the
connection. The header deadline is five seconds. On raw TCP, Weiche waits up to
250 ms for the first byte so a backend can send a greeting first. UDP and HTTP/3
bypass this setting.

= HTTPRoute <http>

`HTTPRoute` attaches to `HTTP` and `HTTPS` listeners. Hostname intersections
follow Gateway API precedence (exact hostnames before wildcards, then longest
wildcard suffix).

== Matching <matching>

A rule matches when any entry in `matches` succeeds. All predicates within that
entry must match. For a given hostname, Weiche prefers exact paths, then the
longest matching segment prefix, then regexes. A method match, more header
predicates and more query predicates break ties in that order.

- *Path*: `PathPrefix` (default `/`), `Exact`, or `RegularExpression` (Rust
  regex syntax, checked when compiling the rule). A prefix of `/api` matches
  `/api/orders` and excludes `/apiv2`.
- *Method* — match methods such as `GET` or `POST`. The proxy returns `501` for
  `CONNECT` before route selection.
- *Headers* and *query parameters*: `Exact` or `RegularExpression`. When a match
  lists duplicate header or query parameter names, the first entry wins. Weiche
  compares header names case-insensitively. It decodes query parameters and uses
  the first value for each case-sensitive name.

== Filters and traffic splitting <filters>

Weiche selects a backend by its `weight` within the matched rule. The default is
`1`. A weight of `0` removes that backend from selection. The following filters
can modify the request or response.

- `RequestHeaderModifier` (`set`, `add`, `remove`) — supported on rules and
  individual `backendRefs`.
- `ResponseHeaderModifier` (`set`, `add`, `remove`) — supported on rules and
  individual `backendRefs`.
- `RequestRedirect` — supports `scheme` (`http`/`https`), `hostname`, `port`,
  `path` (`ReplaceFullPath` or `ReplacePrefixMatch`), and status codes `301`,
  `302` (default), `303`, `307`, and `308`.
- `URLRewrite` — supports `hostname` and `path` (`ReplaceFullPath` or
  `ReplacePrefixMatch`) on rules and `backendRefs`. `ReplacePrefixMatch`
  requires a single `PathPrefix` match in the rule.
- `CORS` — configures `allowOrigins`, `allowMethods`, `allowHeaders`,
  `exposeHeaders`, `allowCredentials`, and `maxAge` (default `5` seconds).

`RequestRedirect` and `URLRewrite` cannot be combined on the same rule or
between a rule and its backend filters (`IncompatibleFilters`).

== Timeouts <timeouts>

`HTTPRoute` rules support GEP-2257 `timeouts.request` (total request budget) and
`timeouts.backendRequest` (per-backend attempt budget) using `ms`, `s`, `m`, and
`h` units. A value of `0s` disables the corresponding timeout. When both fields
are omitted, the proxy allows ten seconds for response headers. Configured
deadlines also cover body streaming.

== Retries <retries>

An `HTTPRoute` rule can configure `retry` with `attempts` (additional retries,
default `1`, `0` disables retries), `codes` (retryable backend HTTP status codes
in the range 400–599), and `backoff` (fixed delay, default `25ms`). Each retry
selects an endpoint of the same weighted Service. Each attempt gets a fresh
`timeouts.backendRequest` budget. Backoff and all attempts share the overall
`timeouts.request` deadline.

An undispatched request can be retried for any method. After dispatch, a listed
response code or an upstream HTTP/2 `REFUSED_STREAM` can trigger a retry.
Retrying a timeout after dispatch requires an idempotent method. Replay requires
a complete captured upload of at most 32 KiB. Upgrades can only be retried
before dispatch.

== Upstream protocols (`appProtocol`) <app-protocol>

Weiche inspects `Service.spec.ports[].appProtocol` to select the upstream
transport protocol:

#table(
  columns: 3,
  table.header([`appProtocol`], [Upstream transport], [BackendTLSPolicy]),
  [Omitted, `http`, `kubernetes.io/http`],
  [HTTP/1.1 with TLS when a policy applies],
  [Optional],

  [`https`], [HTTP/1.1 over TLS], [Required],
  [`kubernetes.io/h2c`],
  [Cleartext HTTP/2 (prior knowledge)],
  [Must not be set],

  [`h2`], [HTTP/2 over TLS], [Required],
  [`kubernetes.io/ws`], [HTTP/1.1 + WebSocket upgrade], [Must not be set],
  [`kubernetes.io/wss`], [HTTP/1.1 over TLS + WebSocket upgrade], [Required],
)

If a `Service` port declares an `appProtocol` that requires TLS without a
matching `BackendTLSPolicy` (or declares a cleartext protocol while a
`BackendTLSPolicy` targets it), the route reports `ResolvedRefs: False` with
reason `UnsupportedProtocol`.

== Example <http-example>

For a matching GET request to `/v2/orders`, Weiche sends `/orders` upstream. The
rule sends 20% of matching requests to `api-v2` and 80% to `api-v1`. A 503
permits one retry against the selected Service.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: api
  namespace: apps
spec:
  parentRefs:
    - name: public
      namespace: edge-gateways
      sectionName: https
  hostnames:
    - api.example.com
  rules:
    - name: v2-canary
      matches:
        - path:
            type: PathPrefix
            value: /v2
          method: GET
          headers:
            - name: x-canary
              value: "true"
      filters:
        - type: URLRewrite
          urlRewrite:
            path:
              type: ReplacePrefixMatch
              replacePrefixMatch: /
        - type: ResponseHeaderModifier
          responseHeaderModifier:
            set:
              - name: x-served-by
                value: weiche
      timeouts:
        request: 15s
        backendRequest: 5s
      retry:
        attempts: 1
        codes: [503]
        backoff: 25ms
      backendRefs:
        - name: api-v2
          port: 8080
          weight: 20
        - name: api-v1
          port: 8080
          weight: 80
```

= GRPCRoute <grpc>

`GRPCRoute` attaches to `HTTP` and `HTTPS` listeners and forwards matched calls
to upstream Kubernetes `Service`s over HTTP/2 (either cleartext `h2c` or HTTP/2
over TLS when paired with a `BackendTLSPolicy`).

Weiche recognizes native gRPC as an HTTP/2 or HTTP/3 POST with content type
`application/grpc`, optionally with a codec suffix such as `+proto`. A host with
a matching GRPCRoute hostname uses the gRPC routing table for these requests. An
unmatched RPC returns `grpc-status: 12`. Hosts with only HTTPRoutes use HTTP
matching.

- Match by gRPC `method.service` and/or `method.method` using `Exact` or
  `RegularExpression`, plus request `headers`.
- Apply `RequestHeaderModifier` and `ResponseHeaderModifier` filters on rules
  and individual `backendRefs`.
- Split traffic across multiple weighted `backendRefs`.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: GRPCRoute
metadata:
  name: payments
  namespace: apps
spec:
  parentRefs:
    - name: public
      namespace: edge-gateways
      sectionName: https
  hostnames:
    - grpc.example.com
  rules:
    - name: charge
      matches:
        - method:
            service: payments.v1.Billing
            method: Charge
      backendRefs:
        - name: billing-svc
          port: 50051
```

= TLSRoute <tls>

`TLSRoute` attaches to `Gateway` listeners with `protocol: TLS` and
`tls.mode: Passthrough`. The proxy reads the TLS ClientHello SNI without
terminating encryption and streams the raw TCP connection to a weighted backend
endpoint.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: passthrough
  namespace: edge-gateways
spec:
  gatewayClassName: weiche
  listeners:
    - name: tls
      protocol: TLS
      port: 443
      hostname: "*.internal.example.com"
      tls:
        mode: Passthrough
      allowedRoutes:
        namespaces:
          from: Selector
          selector:
            matchLabels:
              kubernetes.io/metadata.name: security
---
apiVersion: gateway.networking.k8s.io/v1
kind: TLSRoute
metadata:
  name: vault
  namespace: security
spec:
  parentRefs:
    - name: passthrough
      namespace: edge-gateways
  hostnames:
    - vault.internal.example.com
  rules:
    - backendRefs:
        - name: vault
          port: 8200
```

Each `TLSRoute` accepts a single rule with one or more weighted `backendRefs`.
If two `TLSRoute`s claim the same effective hostname on a listener, the oldest
route takes precedence.

= TCPRoute and UDPRoute <l4>

`TCPRoute` and `UDPRoute` attach to raw `TCP` and `UDP` listeners respectively.
Listeners for these protocols must omit `hostname` and `tls`. Each route
specifies a single rule with weighted `backendRefs`. If multiple routes compete
for the same socket, Weiche keeps the oldest eligible route. Set `protocol: UDP`
on the Service port for a UDP backend.

- *`TCPRoute`*: accepts TCP connections and proxies them bidirectionally to
  ready endpoints of the selected backend `Service`.
- *`UDPRoute`*: relays UDP datagrams to weighted backend endpoints and tracks
  per-client return flows so backend replies return to the originating client.
  Idle UDP flows expire after 30 seconds.

The following Gateway exposes DNS over both transports on port 53. The
`resolver` Service in `data` needs two named ports, one TCP and one UDP, both
numbered 53. Each route selects its listener by name.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: dns
  namespace: edge-gateways
spec:
  gatewayClassName: weiche
  listeners:
    - name: dns-tcp
      protocol: TCP
      port: 53
      allowedRoutes:
        namespaces:
          from: Selector
          selector:
            matchLabels:
              kubernetes.io/metadata.name: data
    - name: dns-udp
      protocol: UDP
      port: 53
      allowedRoutes:
        namespaces:
          from: Selector
          selector:
            matchLabels:
              kubernetes.io/metadata.name: data
---
apiVersion: gateway.networking.k8s.io/v1
kind: TCPRoute
metadata:
  name: dns
  namespace: data
spec:
  parentRefs:
    - name: dns
      namespace: edge-gateways
      sectionName: dns-tcp
  rules:
    - backendRefs:
        - name: resolver
          port: 53
---
apiVersion: gateway.networking.k8s.io/v1
kind: UDPRoute
metadata:
  name: dns
  namespace: data
spec:
  parentRefs:
    - name: dns
      namespace: edge-gateways
      sectionName: dns-udp
  rules:
    - backendRefs:
        - name: resolver
          port: 53
```

= Upstream TLS with BackendTLSPolicy <backend-tls>

Use `BackendTLSPolicy` (`gateway.networking.k8s.io/v1`) to require TLS and
certificate verification when Weiche connects to an upstream `Service`.

- A `BackendTLSPolicy` must reside in the same namespace as its target `Service`
  and specify a single `targetRefs` entry (`group: ""`, `kind: Service`, with
  optional `sectionName` matching a named `Service` port).
- `validation.hostname` supplies the upstream SNI and the default certificate
  identity. Set `validation.subjectAltNames` to authenticate against an explicit
  list of DNS or URI identities; the leaf certificate must match at least one
  entry and chain to a configured root.
- Provide trust roots via either a single same-namespace `ConfigMap` in
  `validation.caCertificateRefs` containing `ca.crt` (in `data` or
  `binaryData`), or `validation.wellKnownCACertificates: System` to use the
  container's system CA store.
- When multiple policies target the same `Service`, an explicit `sectionName`
  match takes precedence over a Service-wide policy, followed by the oldest
  policy and then lexical name. Overridden policies report `Accepted: False`
  (`Conflicted`).

This example assumes that port 8080 on `api-v2` is named `https` and speaks TLS.
Weiche sends the Service DNS name as SNI and checks the SPIFFE URI in the leaf
certificate against the configured identity.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: BackendTLSPolicy
metadata:
  name: api-upstream-tls
  namespace: apps
spec:
  targetRefs:
    - group: ""
      kind: Service
      name: api-v2
      sectionName: https
  validation:
    hostname: api-v2.apps.svc.cluster.local
    subjectAltNames:
      - type: URI
        uri: spiffe://example.com/ns/apps/sa/api-v2
    caCertificateRefs:
      - group: ""
        kind: ConfigMap
        name: internal-ca
```
