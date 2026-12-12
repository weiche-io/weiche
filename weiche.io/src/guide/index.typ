#import "/page.typ": article
#import "/meta.typ": site
#import "meta.typ"

#show: article.with(meta)

#let blob = site.repository + "/blob/" + site.source-ref + "/"

= Prepare a cluster <prerequisites>

This walkthrough builds Weiche from the #link(
  site.repository + "/tree/" + site.source-ref,
)[`codex` branch] and sends an HTTP request through a local kind cluster. Use
Docker, kind, kubectl, Helm and curl on a host whose Linux kernel permits
`io_uring` in the proxy pods.

```sh
git clone --branch codex https://github.com/weiche-io/weiche.git
cd weiche
kind create cluster --name weiche
docker build -t weiche:codex .
kind load docker-image weiche:codex --name weiche
```

For an existing cluster, make the image available to every node and use its
repository and tag in the Helm command. Check your kubectl context before
installing cluster-wide resources.

= Install Gateway API CRDs <crds>

Apply the #link(blob + "weiche-gtwapi/manifests/source.json")[Gateway API v1.7.0
  standard channel] manifests included in the checkout.

```sh
kubectl apply --server-side -f weiche-gtwapi/manifests/standard-install.yaml
kubectl wait --for=condition=Established --timeout=90s \
  crd/gatewayclasses.gateway.networking.k8s.io
```

= Install Weiche <install>

Install one Helm release per cluster. The controller runs in `weiche-system`.
The `gatewayNamespaces` list authorizes it to provision proxies in
`edge-gateways`. Create that namespace first and restrict who can run workloads
there. Review the #link("../security/#permissions")[reader permissions] before
deploying on a shared cluster.

```sh
kubectl create namespace edge-gateways
helm install weiche ./charts/weiche \
  --namespace weiche-system --create-namespace \
  --set 'gatewayNamespaces={edge-gateways}' \
  --set image.repository=weiche --set image.tag=codex
kubectl -n weiche-system rollout status deployment/weiche
```

The chart defaults to an internal `ClusterIP` Service per Gateway. On a cluster
with a load balancer controller, add `--set proxy.service.type=LoadBalancer` to
the install command to request external addresses.

= Create a GatewayClass <gatewayclass>

The platform administrator creates the cluster-scoped `GatewayClass` separately
from Helm. The #link(blob + "test/gatewayclass.yaml")[example manifest] names it
`weiche` and sets `spec.controllerName` to `weiche.io/gateway-controller`. The
controller accepts every class with this controller name and no `parametersRef`.

```sh
kubectl apply -f test/gatewayclass.yaml
kubectl wait --for=condition=Accepted gatewayclass/weiche --timeout=90s
```

= Expose your first service <first-route>

Deploy the #link(blob + "test/k8s/echo.yaml")[echo backend] in `default`. It
listens on port 8080 and returns the value of the `msg` query parameter at
`/echo`.

```sh
kubectl -n default apply -f test/k8s/echo.yaml
kubectl -n default rollout status deployment/echo
```

Save the following as `public.yaml`. The listener admits routes from `default`
by matching the namespace label. The route references a Service in its own
namespace, so it needs no `ReferenceGrant`.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: public
  namespace: edge-gateways
spec:
  gatewayClassName: weiche
  listeners:
    - name: http
      protocol: HTTP
      port: 80
      allowedRoutes:
        namespaces:
          from: Selector
          selector:
            matchLabels:
              kubernetes.io/metadata.name: default
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: echo
  namespace: default
spec:
  parentRefs:
    - name: public
      namespace: edge-gateways
      sectionName: http
  hostnames:
    - echo.example.com
  rules:
    - backendRefs:
        - name: echo
          port: 8080
```

= Verify the route <verify>

Wait for the listener, then check that the route's parent reports both
`Accepted: True` and `ResolvedRefs: True`. A programmed listener can serve other
routes even when this one has an invalid backend.

```sh
kubectl apply -f public.yaml
kubectl -n edge-gateways wait --for=condition=Programmed gateway/public --timeout=120s
kubectl -n default describe httproute echo
kubectl -n edge-gateways port-forward service/public 8080:80
```

Leave the port forward running. In a second terminal, send a request with the
hostname from the route. The response body should be `hello`.

```sh
curl -fsS -H 'Host: echo.example.com' 'http://127.0.0.1:8080/echo?msg=hello'
```

If the request fails, #link("../operations/#diagnose")[trace it from the Gateway
  to the backend]. To finish the local walkthrough, stop the port forward with
Ctrl+C and remove the disposable cluster with
`kind delete cluster --name weiche`.
