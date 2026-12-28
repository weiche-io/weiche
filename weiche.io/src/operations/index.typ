#import "/page.typ": article
#import "meta.typ"

#show: article.with(meta)

= Diagnose a failed request <diagnose>

The commands below use the `public` Gateway and `echo` route from the #link(
  "../guide/",
)[guide]. Start with the object that owns each decision.

```sh
kubectl describe gatewayclass weiche
kubectl -n edge-gateways describe gateway public
kubectl -n edge-gateways get deployment/public service/public
kubectl -n default describe httproute echo
kubectl -n default get endpointslices -l kubernetes.io/service-name=echo -o yaml
```

#table(
  columns: 2,
  table.header([Symptom], [Where to look]),
  [No Gateway status],
  [Check that the named class exists, has controller name
    `weiche.io/gateway-controller` and reports `Accepted=True`. Inspect the
    controller logs for watch or leader election errors.],

  [`NamespaceNotAllowed`],
  [Compare the Gateway namespace with `gatewayNamespaces`. A route namespace
    only needs permission from the listener.],

  [Zero desired proxy replicas],
  [Check `proxy.replicas` and individual listener conditions. A missing TLS
    Secret or conflicting ports can leave the Gateway with no usable listener.],

  [`Programmed=False`],
  [Check the Service address, proxy readiness and the #link(
      "../architecture/#readiness",
    )[configuration acknowledgement]. For `AddressNotUsable`, compare the
    requested IPs with the #link("../reference/#addresses")[Service address
      policy].],

  [`NoResources`],
  [Read the controller logs. A same-name object owned by another workload can
    block creation. Check owner references before changing any resource.],

  [Route rejected],
  [Compare the parent name, namespace, listener name and port. Check allowed
    namespaces, route kinds and hostname overlap.],

  [Route accepted with `ResolvedRefs=False`],
  [Check the Service name and port, cross-namespace grant, `appProtocol` and
    backend TLS policy. For `PartiallyInvalid=True`, read the condition message
    for rejected rule indexes.],
)

Check readiness on a running proxy with the kubelet's probe command.

```sh
kubectl -n edge-gateways exec deployment/public -- /usr/local/bin/weiche ready
```

= Interpret HTTP responses <responses>

Inspect the #link("../reference/#logs")[JSON access event] for the request. Use
`route_kind`, `route_namespace`, `route` and `rule_index` to locate the matching
rule. Check `backend` for the selected Service and `backend_addr` for the last
attempted endpoint. For a `503`, `outcome="no_endpoints"` means Weiche found no
ready endpoint. With `outcome="backend"`, the backend returned the `503`.

```sh
kubectl -n weiche-system logs deployment/weiche --all-pods=true --tail=50
kubectl -n edge-gateways logs deployment/public --all-pods=true --tail=50
```

#table(
  columns: 2,
  table.header([Local response], [What to check]),
  [`404`], [Check the request hostname, path, method and route matches.],
  [`421`],
  [The TLS connection selected a different listener by SNI. Open a new
    connection for the requested hostname.],

  [`500`],
  [The chosen backend reference is invalid. Check `ResolvedRefs` on the route
    parent.],

  [`502`],
  [Check endpoint reachability, upstream protocol and TLS verification in the
    proxy logs.],

  [`503`],
  [Check EndpointSlice port names, transport and ready endpoints. Weiche skips
    terminating and non-serving endpoints.],

  [`504`],
  [Check the backend attempt and overall request deadlines, including time spent
    on retries.],
)

For native gRPC, inspect `grpc-status` even on HTTP 200. Weiche uses `12` for an
unmatched RPC, `14` for backend failures and `4` for a timeout. In the access
log, `status` records the HTTP response code. Check `outcome` for local errors
such as `no_route`, `invalid_backend` or `timeout`.

= Inspect metrics <metrics>

The controller serves `/metrics` on TCP port 9090 by default. Enable proxy
metrics with the following Helm values. Pick a different port if a Gateway
already uses TCP 9090. The exporter listens on the pod directly, outside the
Gateway Service.

```yaml
proxy:
  metrics:
    enabled: true
    port: 9090
```

For a quick check, forward the proxy port and run curl in a second terminal.

```sh
kubectl -n edge-gateways port-forward deployment/public 19090:9090
```

```sh
curl -fsS http://127.0.0.1:19090/metrics
```

The #link("../reference/#metrics")[bundled scrape configuration] adds
`namespace`, `pod`, `release` and `weiche_role` labels, plus `gateway` for
proxies. The proxy counts each request once under its selected route.
`namespace` identifies the proxy's namespace and `route_namespace` identifies
the namespace of the HTTPRoute or GRPCRoute.

For requests per second by HTTPRoute and status class on `public`, run this
query. The `echo` route from the guide appears under
`route_namespace="default"`.

```promql
sum by (route_namespace, route, status) (
  rate(weiche_route_requests_total{
    namespace="edge-gateways", gateway="public", route_kind="HTTPRoute"
  }[5m])
)
```

To see all traffic through the Gateway, sum across routes. This includes
GRPCRoute requests and requests that never matched a rule. The latter have
`route_kind="unmatched"`, `route_namespace="-"` and `route="-"`.

```promql
sum by (protocol, status) (
  rate(weiche_route_requests_total{
    namespace="edge-gateways", gateway="public"
  }[5m])
)
```

The counter reports cancelled requests as `status="cancelled"`. The duration
histogram covers completed requests through downstream response encoding. For
the 95th percentile in seconds by Gateway, sum the buckets across routes and
replicas before calculating the quantile.

```promql
histogram_quantile(0.95,
  sum by (namespace, gateway, le) (
    rate(weiche_route_request_duration_seconds_bucket[5m])
  )
)
```

== Check log delivery <log-health>

Expand *Logging* on the *Weiche · Gateways* dashboard. The first three metrics
below separate `kind="operational"` on both roles from `kind="access"` on
proxies.

- `weiche_log_records_written_total` counts records in batches written in full
  to stdout.
- `weiche_log_queue_depth` counts records waiting for the writer. A sustained
  increase can indicate a slow stdout reader.
- `weiche_log_records_dropped_total` counts new records rejected by full queues.
  These drops do not affect request metrics.
- `weiche_log_write_errors_total` counts failed stdout batches. A partial write
  can deliver some records before the error.

= Check controller and proxy health <health>

- Find the replica with `weiche_control_leader == 1` before reading
  `weiche_control_gateways` for states `total`, `accepted` and `programmed`.
  Check `weiche_control_reconciles_total{result="error"}` for failed passes.
- Compare `weiche_ready`, `weiche_snapshot_revision` and
  `weiche_snapshot_reloads_total` on each proxy pod during a configuration
  change.
- Compare `weiche_downstream_connections_active` with
  `weiche_downstream_connections_limit`. Increases in
  `weiche_downstream_connections_rejected_total` indicate global admission
  failures, while `weiche_relay_capacity_rejected_total` tracks routed TCP and
  TLS streams rejected for lack of worker relay capacity.
- Check `weiche_relay_issuer_info`, slot gauges and completion-queue counters
  under `weiche_relay_issuer_` to spot fallback drivers, backpressured relays or
  deferred completion processing. These metrics are always exposed with proxy
  metrics enabled and are documented under #link(
    "../traffic/#worker-metrics",
  )[worker metrics].
- Use `weiche_route_requests_in_flight` to track concurrent work and
  `weiche_route_retries_total` to see how often the proxy retries requests.

= Capture downstream traffic <capture>

When counters and access logs are not enough to explain latency, concurrency
bursts or TCP relay behavior, enable opt-in #link("../traffic/")[traffic
  capture] on a Gateway. Capture writes payload-free timing and research records
per replica without a pod rollout, and exports them as JSON lines with
`weiche trace` and `weiche research`. See #link("../traffic/#activate")[enabling
  and exporting capture] and #link("../traffic/#prometheus")[capture health
  metrics] for commands, sampling trade-offs and storage retention.
