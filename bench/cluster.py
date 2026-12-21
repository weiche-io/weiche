"""Capture public, effective kind configuration and require converged routes."""

import json
from pathlib import Path
import subprocess
import sys
import time
import tomllib


CONTROLLERS = {
    "weiche": "weiche.io/gateway-controller",
    "traefik": "traefik.io/gateway-controller",
    "envoy": "gateway.envoyproxy.io/gatewayclass-controller",
    "nginx": "gateway.nginx.org/nginx-gateway-controller",
}


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def get(*args):
    return json.loads(output("kubectl", "get", *args, "-o", "json"))


def ready(obj, conditions, *required):
    generation = obj["metadata"]["generation"]
    good = {c["type"] for c in conditions if c["status"] == "True"
            and c.get("observedGeneration") == generation}
    return good.issuperset(required)


def runtime(pod, pods, previous):
    """Bind the locked dependency and image to the workers that actually started."""
    root = Path(__file__).resolve().parents[1]
    revision = output("git", "-C", str(root), "rev-parse", "HEAD")
    lock = tomllib.loads((root / "Cargo.lock").read_text())
    source, = (p["source"] for p in lock["package"] if p["name"] == "stellio")
    url, _, commit = source.partition("#")
    if not commit or url != f"git+https://github.com/weiche-io/stellio.git?rev={commit}":
        raise ValueError("expected a pinned GitHub revision of Stellio")
    # Startup logs can rotate during a long run. Reuse the initial observation
    # only while the exact same containers are alive and have never restarted.
    if previous is not None:
        if previous["pods"] != pods:
            raise ValueError("pod or container identity changed during measurement")
        workers = previous["runtime"]["workers"]
    else:
        workers = startup(pod, pods["weiche"]["name"])
    check_workers(pods, revision, workers)
    return dict(weiche=revision, stellio=commit, workers=workers)


def startup(pod, container):
    # The BPF loader may write plain text alongside structured worker events.
    workers = []
    for line in output("kubectl", "logs", pod, "-c", container).splitlines():
        if not line.startswith("{"):
            continue
        fields = json.loads(line).get("fields", {})
        if fields.get("message") == "starting proxy worker":
            workers.append({key: fields[key] for key in ("worker", "runtime", "relay", "fallback", "capacity")})
    workers.sort(key=lambda event: event["worker"])
    return workers


def check_workers(pods, revision, workers):
    proxy = pods["weiche"]
    expected = f"localhost/weiche:{revision}"
    if any(pods[key]["image"] != expected for key in ("controller", "weiche")):
        raise ValueError(f"expected the checkout image {expected}")
    if proxy["imageID"] != pods["controller"]["imageID"]:
        raise ValueError("controller and proxy images differ")

    if proxy["workers"].get("WEICHE_WORKERS") != "2" or [
        (w["worker"], w["runtime"]) for w in workers
    ] != [(0, "stellio"), (1, "stellio")]:
        raise ValueError("expected both Stellio workers in the live proxy")


def snapshot(previous):
    pods = {}
    proxy = None
    for pod in get("pods", "-l", "bench-role")["items"]:
        role = pod["metadata"]["labels"]["bench-role"]
        if role == "weiche":
            proxy = pod["metadata"]["name"]
        # The Envoy pod also runs a shutdown manager. Only the actual
        # proxy is subject to the common limits. Keep both identities.
        statuses = {s["name"]: s for s in pod["status"].get("containerStatuses", [])}
        if pod["metadata"].get("deletionTimestamp") or not all(s["ready"] for s in statuses.values()):
            return
        for c in pod["spec"]["containers"]:
            key = "envoy-shutdown" if (role, c["name"]) == ("envoy", "shutdown-manager") else role
            if key in pods or c["name"] not in statuses:
                return
            status = statuses[c["name"]]
            pods[key] = dict(uid=pod["metadata"]["uid"], image=c["image"], name=c["name"],
                             imageID=status["imageID"], containerID=status["containerID"],
                             restarts=status["restartCount"],
                             resources=c["resources"],
                             workers={e["name"]: e.get("value", e.get("valueFrom")) for e in c.get("env", [])
                                      if e["name"] in ("WEICHE_WORKERS", "GOMAXPROCS", "RUST_LOG")})
    if set(pods) != {*CONTROLLERS, "origin", "controller", "envoy-controller",
                     "envoy-shutdown", "nginx-controller"}:
        return
    for role in CONTROLLERS:
        if pods[role]["resources"].get("limits") != {"cpu": "2", "memory": "1Gi"}:
            raise ValueError(f"unexpected limits for {role}")
    gateways = get("gateways", *(g + "-bench" for g in CONTROLLERS))["items"]
    for gateway in gateways:
        if not ready(gateway, gateway.get("status", {}).get("conditions", []), "Accepted", "Programmed"):
            return
    route = get("httproute", "bench")
    parents = {(p["parentRef"]["name"], p["controllerName"])
               for p in route.get("status", {}).get("parents", [])
               if ready(route, p["conditions"], "Accepted", "ResolvedRefs")}
    if parents != {(f"{g}-bench", controller) for g, controller in CONTROLLERS.items()}:
        return
    upstream = get("upstreamsettingspolicy", "bench-origin")
    if not any(a["controllerName"] == CONTROLLERS["nginx"]
               and a["ancestorRef"]["name"] == "nginx-bench"
               and ready(upstream, a["conditions"], "Accepted", "Programmed")
               for a in upstream.get("status", {}).get("ancestors", [])):
        return
    return dict(runtime=runtime(proxy, pods, previous), pods=pods,
                gateways={g["metadata"]["name"]: g["spec"] for g in gateways},
                route=route["spec"], attached=sorted(map(list, parents)),
                services={s["metadata"]["name"]: s["spec"] for s in
                          get("services", "origin", *(g + "-entry" for g in CONTROLLERS))["items"]},
                envoy=get("envoyproxy", "bench")["spec"],
                nginx=get("nginxproxy")["items"][0]["spec"], nginx_upstream=upstream["spec"],
                charts={c["name"]: c["chart"] for c in json.loads(output("helm", "list", "-o", "json"))},
                gateway_api=get("crd", "gateways.gateway.networking.k8s.io")
                ["metadata"]["annotations"]["gateway.networking.k8s.io/bundle-version"],
                k8s=json.loads(output("kubectl", "version", "-o", "json"))["serverVersion"]["gitVersion"],
                topology="single kind node, kindnet, loopback NodePorts, shared client host",
                cpu_scope="Traefik includes its controller. Other controllers and the Envoy shutdown manager are separate.")


if __name__ == "__main__":
    if output("kubectl", "config", "current-context") != "kind-weiche-bench":
        sys.exit("expected isolated kind-weiche-bench context")
    dest = Path(sys.argv[1])
    previous = json.loads(dest.read_text()) if dest.exists() else None
    for _ in range(60):
        config = snapshot(previous)
        if config:
            if previous is not None and previous != config:
                sys.exit("cluster configuration or pod identity changed")
            dest.write_text(json.dumps(config, indent=2) + "\n")
            print(config["runtime"]["stellio"])
            break
        time.sleep(2)
    else:
        sys.exit("gateway, route or pod readiness timed out")
