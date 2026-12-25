# Weiche

[Weiche](https://weiche.io/) implements the Kubernetes Gateway API for HTTP,
gRPC, TLS passthrough, TCP and UDP. This chart installs the controller, which
creates a dedicated proxy Deployment and Service for each Gateway.

## Install

Use Linux nodes that allow `io_uring` in proxy pods. Install the
[Gateway API standard CRDs](https://weiche.io/guide/#crds) first and review
the [controller permissions](https://weiche.io/security/#permissions).

Install one release per cluster. This example runs the controller in
`weiche-system` and allows it to create proxies in `edge-gateways`.

```sh
kubectl create namespace edge-gateways
helm install weiche oci://ghcr.io/weiche-io/charts/weiche \
  --namespace weiche-system --create-namespace \
  --set 'gatewayNamespaces={edge-gateways}'
kubectl -n weiche-system rollout status deployment/weiche
```

## Route traffic

[Create a GatewayClass and test your first HTTPRoute](https://weiche.io/guide/#gatewayclass).
The chart defaults to an internal `ClusterIP` Service. If your cluster provides
a load balancer, set `proxy.service.type=LoadBalancer` for external access.

[Helm values](https://weiche.io/reference/#helm-values) ·
[Routing examples](https://weiche.io/routing/) ·
[Troubleshooting](https://weiche.io/operations/#diagnose) ·
[Source code](https://github.com/weiche-io/weiche)
