#import "/page.typ": article
#import "/meta.typ": site
#import "meta.typ"

#show: article.with(meta)

#let blob = site.repository + "/blob/" + site.source-ref + "/"

= Controller scope <scope>

Install one release per cluster. The chart reserves the fixed
`weiche-gateway-controller` ClusterRoleBinding. For redundancy increase
`controller.replicas`. One replica holds the writer Lease at a time.

Create one or more classes separately from Helm. A class can have any valid
name. Set the Gateway's `spec.gatewayClassName` to that name and omit
`spec.parametersRef` on the class.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: GatewayClass
metadata:
  name: weiche
spec:
  controllerName: weiche.io/gateway-controller
```

All matching classes share the same proxy defaults and `gatewayNamespaces`. The
latter controls provisioning. Use #link("../routing/#attachment")[listener
  policy] to control route attachment.

= Helm values <helm-values>

The #link(blob + "charts/weiche/values.yaml")[Weiche Helm chart] installs the
controller, RBAC, proxy settings and monitoring resources.

== Image and release <image>

#table(
  columns: 3,
  table.header([Key], [Default], [Description]),
  [`nameOverride`], [`""`], [Override the chart name used in resource names.],
  [`fullnameOverride`], [`""`], [Override the full release resource prefix.],
  [`image.repository`],
  [`ghcr.io/weiche-io/weiche`],
  [Container image repository for controller and proxy pods.],

  [`image.tag`],
  [`""`],
  [Image tag override. Empty uses `Chart.yaml` `appVersion`.],

  [`image.pullPolicy`], [`IfNotPresent`], [Kubernetes image pull policy.],
  [`imagePullSecrets`],
  [`[]`],
  [Pull secrets attached to controller and proxy pods. Must exist in every
    authorized Gateway namespace.],

  [`gatewayNamespaces`],
  [`[]`],
  [Existing namespaces where the controller may provision proxy workloads. Empty
    authorizes only the release namespace.],
)

== Controller workload <controller>

#table(
  columns: 3,
  table.header([Key], [Default], [Description]),
  [`controller.replicas`],
  [`1`],
  [Number of controller replicas (active-standby via `Lease` election).],

  [`controller.resources`],
  [`50m` CPU / `32Mi`–`128Mi` RAM],
  [Resource requests and limits for the controller container.],

  [`controller.terminationGracePeriodSeconds`],
  [`10`],
  [Grace period before killing the controller pod on shutdown.],

  [`controller.log.level`], [`info`], [Log filter passed via `RUST_LOG`.],

  [`controller.seccompProfile`],
  [`{type: Unconfined}`],
  [Seccomp profile for controller pods. Serving metrics requires a profile that
    allows `io_uring`.],

  [`controller.metrics.enabled`, `controller.metrics.port`],
  [`true`, `9090`],
  [Expose Prometheus `/metrics` on the controller pod. If `io_uring` is blocked,
    the controller logs a warning and continues without the metrics listener.],

  [`controller.nodeSelector`, `controller.tolerations`, `controller.affinity`,
    `controller.topologySpreadConstraints`, `controller.priorityClassName`],
  [Empty],
  [Standard Kubernetes pod scheduling controls.],

  [`controller.podLabels`, `controller.podAnnotations`],
  [`{}`],
  [Extra labels and annotations on controller pods.],

  [`controller.extraEnv`],
  [`[]`],
  [Additional environment variables on the controller container.],
)

== Proxy workload, Service and HTTP/3 <proxy>

#table(
  columns: 3,
  table.header([Key], [Default], [Description]),
  [`proxy.replicas`],
  [`1`],
  [Desired replicas per Gateway. Weiche uses zero while no listener is usable.],

  [`proxy.bindAddress`], [`"::"`], [Local IP address bound by proxy listeners.],
  [`proxy.hostNetwork`],
  [`false`],
  [Run proxy pods on the host network (adds `NET_BIND_SERVICE` and defaults
    `dnsPolicy` to `ClusterFirstWithHostNet`).],

  [`proxy.dnsPolicy`], [`""`], [Optional pod `dnsPolicy` override.],
  [`proxy.terminationGracePeriodSeconds`],
  [`30`],
  [Grace period for proxy pods to drain active connections.],

  [`proxy.seccompProfile`],
  [`{type: Unconfined}`],
  [Seccomp profile for proxy pods. Must permit `io_uring` syscalls.],

  [`proxy.resources`],
  [`100m` CPU / `64Mi`–`256Mi` RAM],
  [Resource requests and limits for each proxy container.],

  [`proxy.log.level`], [`info`], [Log filter passed via `RUST_LOG`.],

  [`proxy.nodeSelector`, `proxy.tolerations`, `proxy.affinity`,
    `proxy.topologySpreadConstraints`,
    `proxy.priorityClassName`],
  [Empty],
  [Standard Kubernetes pod scheduling controls (`kubernetes.io/os: linux` is
    always merged).],

  [`proxy.podLabels`, `proxy.podAnnotations`],
  [`{}`],
  [Extra labels and annotations on proxy pods.],

  [`proxy.extraEnv`],
  [`[]`],
  [Extra variables such as `WEICHE_WORKERS` or `WEICHE_TRAFFIC_DIR`. An explicit
    `RUST_LOG` here takes precedence over `proxy.log.level`.],

  [`proxy.service.type`],
  [`ClusterIP`],
  [Service type for provisioned Gateway Services (`ClusterIP`, `LoadBalancer`,
    or `NodePort`).],

  [`proxy.service.ipFamilyPolicy`],
  [`PreferDualStack`],
  [IP family policy (`SingleStack`, `PreferDualStack`, or `RequireDualStack`).],

  [`proxy.service.ipFamilies`],
  [`[]`],
  [Optional ordered list of IP families (`IPv4`, `IPv6`).],

  [`proxy.service.externalTrafficPolicy`],
  [`""`],
  [Optional `Cluster` or `Local` traffic policy for `LoadBalancer` or `NodePort`
    Services.],

  [`proxy.service.annotations`],
  [`{}`],
  [Default annotations merged onto every provisioned Gateway Service.],

  [`proxy.http3.enabled`],
  [`false`],
  [Bind QUIC v1 (`h3`) UDP listeners alongside terminating HTTPS listeners and
    expose UDP ports on Gateway Services.],

  [`proxy.http3.advertisedPort`],
  [`null`],
  [Optional external UDP port (`1`–`65535`) advertised in `Alt-Svc` when
    different from the listener port.],

  [`proxy.metrics.enabled`, `proxy.metrics.port`],
  [`false`, `9090`],
  [Expose Prometheus `/metrics` on each proxy pod.],
)

= Gateway infrastructure and addresses <addresses>

Use a Gateway name valid for a Kubernetes Service. Reserve it in the Gateway
namespace for the #link("../architecture/#control-plane")[owned resources].
`spec.infrastructure.labels` and `spec.infrastructure.annotations` propagate to
the Deployment, Service and proxy pod template. Gateway metadata takes
precedence over platform defaults for shared keys. Weiche reserves its ownership
labels and the proxy configuration annotation. Omit
`spec.infrastructure.parametersRef`.

Leave `spec.addresses` empty for automatic assignment. For a static request, use
IP literals with type `IPAddress`. The Service type determines how Weiche
applies them.

- `ClusterIP` and `NodePort` use `clusterIPs`. A dual-stack request can specify
  one IPv4 and one IPv6 address, in `proxy.service.ipFamilies` order when
  configured. `SingleStack` permits one address.
- `LoadBalancer` accepts at most one requested IP in `loadBalancerIP`. The load
  balancer controller determines assignment. Weiche reports the IPs and
  hostnames in the Service's load balancer ingress status.

Check `Gateway.status.addresses` for assigned addresses. A non-IP request type
produces `UnsupportedAddress`. An invalid IP, incompatible family or rejected
static allocation can produce `AddressNotUsable`.

To accept source addresses from a trusted load balancer, set #link(
  "../routing/#proxy-protocol",
)[`weiche.io/proxy-protocol: "true"`] on `Gateway.metadata.annotations`. To
record opt-in downstream timing and relay telemetry on a Gateway, set #link(
  "../traffic/#activate",
)[`weiche.io/traffic-trace: "true"`] and optional
`weiche.io/traffic-trace-sample-every`. Use `proxy.service.annotations` for
Service settings required by the provider.

= Prometheus and Grafana <metrics>

#table(
  columns: 3,
  table.header([Key], [Default], [Description]),
  [`monitoring.podMonitor.enabled`],
  [`true`],
  [Create a PodMonitor when the CRD is present and at least one role exposes
    metrics.],

  [`monitoring.podMonitor.labels`],
  [`{}`],
  [Match the Prometheus instance's `podMonitorSelector`.],

  [`monitoring.dashboard.enabled`],
  [`true`],
  [Publish the Grafana dashboard ConfigMap in the release namespace.],
)

For standalone Prometheus, use the #link(
  blob + "charts/weiche/prometheus/weiche.yaml",
)[Weiche scrape job] via `scrape_config_files` and set
`monitoring.podMonitor.enabled` to `false` to avoid duplicate scrapes.
Prometheus needs `list` and `watch` permissions on pods in the target
namespaces. See #link("../operations/#metrics")[Operations] for example queries
and #link("../traffic/#prometheus")[Traffic capture] for Stellio relay issuer
and capture health metrics.

The chart puts two dashboards in one ConfigMap labeled `grafana_dashboard: "1"`.
A Grafana dashboard sidecar watching the release namespace can load both. Set
`monitoring.dashboard.enabled` to `false` to opt out.

- #link(blob + "charts/weiche/grafana/weiche.json")[Weiche · Gateways]
  aggregates route traffic for each Gateway, including unmatched requests. Use
  *Proxy namespace* and *Gateway* to filter the data plane and *Controller
  namespace* to filter the control plane. Expand *Logging* to check queue depth,
  throughput, dropped records and failed writes.
- Select *Explore routes* to open #link(
    blob + "charts/weiche/grafana/routes.json",
  )[Weiche · Routes]. Filter by route kind, namespace and name to compare
  HTTPRoute and GRPCRoute traffic with the conditions the controller reports for
  each parent.

= CLI and environment variables <cli>

The `weiche` binary accepts one subcommand with no positional arguments.

- `weiche controller` — starts the Kubernetes Gateway API controller. Reads
  platform installation settings from `/etc/weiche/proxy.json`.
- `weiche proxy` — reads the Gateway UID, HTTP/3 settings and metrics port from
  `/etc/weiche/proxy.json`. The Downward API supplies this file and
  `/etc/weiche/pod-uid`.
- `weiche ready` — prints the configuration version from `/run/weiche/ready`.
  The kubelet probe exits nonzero when this file is absent.
- `weiche trace` — decodes complete `.wct` #link("../traffic/#timing")[timing
    records] from the traffic capture directory and prints v1 JSON lines.
- `weiche research` — prints complete `.wcr` #link(
    "../traffic/#research",
  )[research records] from the traffic capture directory as JSON lines.

== Environment variables <environment>

#table(
  columns: 3,
  table.header([Variable], [Default], [Description]),
  [`RUST_LOG`],
  [`info`],
  [Log filter for controller and proxy, including per-target overrides.],

  [`WEICHE_WORKERS`],
  [Available CPU parallelism minus one, with a minimum of one],
  [Positive integer overriding the number of Stellio worker threads in
    `weiche proxy`.],

  [`WEICHE_TRAFFIC_DIR`],
  [`/var/lib/weiche-traffic`],
  [Directory for `.wct` and `.wcr` capture files used by `weiche proxy`,
    `weiche trace` and `weiche research`. Setting it does not enable capture.
    See #link("../traffic/#storage")[storage and retention].],

  [`WEICHE_METRICS_ADDR`],
  [Unset in binary, `[::]:9090` in chart],
  [Controller metrics socket. Unset or empty disables the listener. The proxy
    reads its port from the projected settings.],

  [`POD_IP`, `POD_UID`],
  [Required for controller],
  [Controller pod IP address and UID.],
)

= HTTP access logs <logs>

At the default `info` level, the proxy records one `weiche::access` event for
each parsed HTTP/1, HTTP/2 or HTTP/3 request. This example follows the #link(
  "../guide/",
)[guide]'s `echo` HTTPRoute through the `public` Gateway.

```json
{
  "timestamp": "2026-11-29T01:02:03.000000Z",
  "level": "INFO",
  "target": "weiche::access",
  "message": "http request",
  "gateway_namespace": "edge-gateways",
  "gateway": "public",
  "listener": "http",
  "route_kind": "HTTPRoute",
  "route_namespace": "default",
  "route": "echo",
  "rule_index": 0,
  "backend_namespace": "default",
  "backend": "echo",
  "backend_addr": "[2001:db8::2]:8080",
  "backend_tls": false,
  "client_addr": "[2001:db8::1]:50123",
  "method": "GET",
  "path": "/hostname",
  "protocol": "HTTP/1.1",
  "status": 200,
  "outcome": "backend",
  "retries": 0,
  "duration_ns": 1523000
}
```

`gateway_namespace`, `gateway` and `listener` identify the Gateway and the
selected listener. The listener is `null` if the request ended before selection.

`route_kind`, `route_namespace` and `route` identify the selected HTTPRoute or
GRPCRoute. `rule_index` gives the matched rule's zero-based position in
`spec.rules`. These four fields are `null` when no rule matched. A local
redirect keeps the matched route and leaves the backend fields `null`.

`backend_namespace` and `backend` identify the selected Service reference.
`backend_addr` and `backend_tls` describe the last attempted endpoint, even if
the connection failed. Both are `null` when no endpoint was attempted. `retries`
counts additional upstream attempts.

`timestamp` records the request start in UTC. `path` preserves the original path
without the query string. `duration_ns` measures elapsed nanoseconds. A
cancelled request has `outcome="cancelled"` and a `null` HTTP `status`.

== Log delivery <log-delivery>

The controller and proxy write JSON lines to stdout. Set
`RUST_LOG=info,weiche::access=off` to keep operational logs only. Access logging
and Prometheus metrics can be enabled independently.

Each HTTP worker has room for 512 access events. Each process has a separate
queue for 1,024 operational records. A background thread serializes access
events and writes both streams in batches. A full queue drops new records so
requests can continue. During shutdown the writer allows up to 500 ms to drain
the remaining batches to a pipe or socket.

See #link("../operations/#log-health")[log delivery metrics] to distinguish
queue drops from stdout failures.

= Built-in proxy runtime defaults <defaults>

#table(
  columns: 2,
  table.header([Setting], [Default]),
  [Downstream connections / flows (global)], [`1024`],
  [Upstream connections (per worker)], [`1024`],
  [Upstream idle connection timeout], [`30s`],
  [TCP listen backlog / `TCP_NODELAY`], [`1024` / `true`],
  [TCP upstream connect timeout], [`10s`],
  [Default HTTP response header timeout], [`10s`],
  [TLS handshake timeout], [`10s`],
  [Listener bind retry interval], [`250ms`],
  [QUIC socket buffers], [`4 MiB` recv & send],
  [Connection drain / worker drain timeout], [`5s` / `6s`],
  [HTTP/1 max headers / max buffer size], [`100` / `32 KiB`],
  [HTTP/2 max concurrent streams], [`128`],
  [QUIC max concurrent bidi streams / idle timeout], [`128` / `30s`],
  [UDP flow idle timeout / socket buffers], [`30s` / `2 MiB` recv & send],
)

= Gateway API support <gateway-api>

Weiche targets the *Gateway API v1.7.0 standard channel* and publishes the
following `supportedFeatures` on `GatewayClass.status.supportedFeatures`:

- *Core & Gateway*: `Gateway`, `GatewayPort8080`, `GatewayInfrastructure`,
  `GatewayStaticAddresses`, `GatewayHTTPListenerIsolation`,
  `GatewayHTTPSListenerDetectMisdirectedRequests`,
  `GatewayRouteHostnameIntersectionPrecedence`, `ReferenceGrant`.
- *HTTPRoute*: `HTTPRoute`, `HTTPRouteNamedRouteRule`, `HTTPRouteParentRefPort`,
  `HTTPRouteDestinationPortMatching`, `HTTPRouteMethodMatching`,
  `HTTPRouteQueryParamMatching`, `HTTPRouteRequestTimeout`,
  `HTTPRouteBackendTimeout`, `HTTPRouteCORS`, `HTTPRouteHostRewrite`,
  `HTTPRoutePathRewrite`, `HTTPRouteBackendURLRewrite`, `HTTPRoutePathRedirect`,
  `HTTPRoutePortRedirect`, `HTTPRouteSchemeRedirect`,
  `HTTPRoute303RedirectStatusCode`, `HTTPRoute307RedirectStatusCode`,
  `HTTPRoute308RedirectStatusCode`, `HTTPRouteResponseHeaderModification`,
  `HTTPRouteBackendRequestHeaderModification`, `HTTPRouteBackendProtocolH2C`,
  `HTTPRouteBackendProtocolWebSocket`, `HTTPRouteRetryCodes`,
  `HTTPRouteRetryConnectionError`.
- *GRPCRoute*: `GRPCRoute`, `GRPCRouteNamedRouteRule`,
  `GRPCRouteRequestHeaderModifier`.
- *Layer 4 & TLS*: `TLSRoute`, `TCPRoute`, `UDPRoute`, `BackendTLSPolicy`,
  `BackendTLSPolicySANValidation`.

= Status conditions <status-conditions>

== GatewayClass <class-conditions>

#table(
  columns: 3,
  table.header([Condition], [Reasons], [Meaning]),
  [`Accepted`],
  [`Accepted`, `InvalidParameters`],
  [Accepted when `parametersRef` is omitted.],
)

== Gateway and listeners <gateway-conditions>

#table(
  columns: 3,
  table.header([Scope / Condition], [Reasons], [Meaning]),
  [Gateway `Accepted`],
  [`Accepted`, `ListenersNotValid`, `NamespaceNotAllowed`, `InvalidParameters`,
    `UnsupportedAddress`],
  [True for an eligible Gateway with at least one accepted listener.
    `ListenersNotValid` can indicate partial success.],

  [Gateway `Programmed`],
  [`Programmed`, `Pending`, `NoResources`, `AddressNotUsable`],
  [See #link("../architecture/#readiness")[readiness and status].],

  [Listener `Accepted`],
  [`Accepted`, `Conflicted`, `ProtocolConflict`, `UnsupportedProtocol`,
    `UnsupportedValue`, `Invalid`],
  [Validation result for the individual listener.],

  [Listener `Conflicted`],
  [`NoConflicts`, `ProtocolConflict`, `HostnameConflict`],
  [Port sharing conflict detection across listeners on the same Gateway.],

  [Listener `ResolvedRefs`],
  [`ResolvedRefs`, `InvalidCertificateRef`, `RefNotPermitted`,
    `InvalidRouteKinds`],
  [Validation of listener TLS `Secret` references and `allowedRoutes.kinds`.],

  [Listener `Programmed`],
  [`Programmed`, `Pending`],
  [Whether the listener is accepted and programmed on the data plane.],
)

== Routes and BackendTLSPolicy <route-conditions>

#table(
  columns: 3,
  table.header([Resource / Condition], [Reasons], [Meaning]),
  [Route `Accepted`],
  [`Accepted`, `NoMatchingParent`, `NotAllowedByListeners`,
    `NoMatchingListenerHostname`, `UnsupportedValue`, `IncompatibleFilters`],
  [Per-`parentRef` attachment and rule validation result.],

  [Route `ResolvedRefs`],
  [`ResolvedRefs`, `InvalidKind`, `RefNotPermitted`, `BackendNotFound`,
    `InvalidBackendTLSPolicy`, `UnsupportedProtocol`],
  [Backend `Service`, `ReferenceGrant`, `appProtocol`, and `BackendTLSPolicy`
    resolution.],

  [Route `PartiallyInvalid`],
  [`UnsupportedValue`],
  [Set to `True` when a route contains both valid rules and rejected rules.],

  [`BackendTLSPolicy` `Accepted`],
  [`Accepted`, `Conflicted`, `Invalid`, `NoValidCACertificate`,
    `TargetNotFound`],
  [Per-Gateway ancestor policy validation and conflict precedence.],

  [`BackendTLSPolicy` `ResolvedRefs`],
  [`ResolvedRefs`, `InvalidCACertificateRef`, `InvalidKind`, `TargetNotFound`],
  [Resolution of the target `Service` port and CA `ConfigMap`.],
)
