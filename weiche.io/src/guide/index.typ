#import "/page.typ": article
#import "meta.typ"

#show: article.with(meta)

= Prerequisites <prerequisites>

Use a Kubernetes cluster with Linux nodes that permit `io_uring` in proxy pods.
You need `kubectl`, Helm and curl, plus permission to install cluster-wide
resources. Check your kubectl context before you begin.

= Install Gateway API CRDs <crds>

Weiche uses the Gateway API v1.7.0 standard channel. If these CRDs are already
installed, continue with the Helm chart.

```sh
kubectl apply --server-side \
  -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.7.0/standard-install.yaml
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
helm install weiche oci://ghcr.io/weiche-io/charts/weiche \
  --namespace weiche-system --create-namespace \
  --set 'gatewayNamespaces={edge-gateways}'
kubectl -n weiche-system rollout status deployment/weiche
```

Helm selects the latest stable chart. The chart uses the matching Weiche image
for the controller and proxies. To pin a release, add `--version` followed by
the chart version.

The chart defaults to an internal `ClusterIP` Service per Gateway. On a cluster
with a load balancer controller, add `--set proxy.service.type=LoadBalancer` to
the install command to request external addresses.

= Create a GatewayClass <gatewayclass>

The platform administrator creates the cluster-scoped `GatewayClass` separately
from Helm. Weiche accepts every class with
`spec.controllerName: weiche.io/gateway-controller` and no `parametersRef`.
Create a class named `weiche` for this example.

```sh
kubectl apply -f - <<'YAML'
apiVersion: gateway.networking.k8s.io/v1
kind: GatewayClass
metadata:
  name: weiche
spec:
  controllerName: weiche.io/gateway-controller
YAML
kubectl wait --for=condition=Accepted gatewayclass/weiche --timeout=90s
```

= Expose your first service <first-route>

Deploy a small HTTP server in `default` and expose it on port 8080. The
`/hostname` endpoint returns the name of the pod serving the request.

```sh
kubectl -n default create deployment echo \
  --image=registry.k8s.io/e2e-test-images/agnhost:2.53 \
  -- /agnhost netexec --http-port=8080
kubectl -n default expose deployment echo --port=8080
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
hostname from the route. The response should contain a pod name starting with
`echo-`.

```sh
curl -fsS -H 'Host: echo.example.com' http://127.0.0.1:8080/hostname
```

If the request fails, #link("../operations/#diagnose")[trace it from the Gateway
  to the backend]. Stop the port forward with Ctrl+C when you finish.
