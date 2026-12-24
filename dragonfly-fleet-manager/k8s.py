"""Read dragonfly-operator instances (CRD dragonflies.dragonflydb.io) through the local kubectl and kubeconfig."""

import base64
import json
import re
import subprocess
import threading
import time

TIMEOUT = 10
FORWARDING = re.compile(r"Forwarding from 127\.0\.0\.1:(\d+)")


def kubectl(*args):
    try:
        r = subprocess.run(["kubectl", *args], capture_output=True, text=True, timeout=TIMEOUT)
    except FileNotFoundError:
        raise RuntimeError("kubectl not found in $PATH")
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"kubectl timed out after {TIMEOUT}s")
    if r.returncode != 0:
        err = r.stderr.strip() or f"kubectl exited {r.returncode}"
        if 'resource type "dragonflies"' in err:
            raise RuntimeError("Dragonfly operator CRD not installed")
        raise RuntimeError(err)
    return r.stdout


def contexts():
    return kubectl("config", "get-contexts", "-o", "name").split()


def servers():
    config = json.loads(kubectl("config", "view", "-o", "json"))
    urls = {c["name"]: c["cluster"].get("server") for c in config.get("clusters") or []}
    return {c["name"]: urls.get(c["context"].get("cluster")) for c in config.get("contexts") or []}


def get(scope, *args):
    where = ["-A"] if scope["namespace"] == "*" else ["-n", scope["namespace"]]
    return json.loads(kubectl("--context", scope["context"], "get", *args, *where, "-o", "json"))["items"]


def pod_ready(pod):
    return any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", []))


def instances(scope):
    dragonflies = get(scope, "dragonflies")
    pods = {}  # (namespace, dragonfly name) -> [pod]
    for p in get(scope, "pods", "-l", "app.kubernetes.io/name=dragonfly"):
        meta = p["metadata"]
        pods.setdefault((meta["namespace"], meta["labels"].get("app")), []).append({
            "name": meta["name"], "uid": meta["uid"], "role": meta["labels"].get("role"), "ready": pod_ready(p),
            "ip": p["status"].get("podIP"), "node": p["spec"].get("nodeName"),
        })
    result = []
    for df in dragonflies:
        ns, name, spec = df["metadata"]["namespace"], df["metadata"]["name"], df["spec"]
        members = sorted(pods.get((ns, name), []), key=lambda p: p["name"])
        service = (spec.get("serviceSpec") or {}).get("name") or name
        result.append({
            "namespace": ns, "name": name, "phase": df.get("status", {}).get("phase"),
            "replicas": spec.get("replicas"), "ready": sum(p["ready"] for p in members),
            "image": spec.get("image"), "service": f"{service}.{ns}.svc.cluster.local:6379",
            "master": next((p["name"] for p in members if p["role"] == "master"), None), "pods": members,
            "auth": (spec.get("authentication") or {}).get("passwordFromSecret"),
        })
    return sorted(result, key=lambda i: (i["namespace"], i["name"]))


def secret(context, namespace, ref):
    data = json.loads(kubectl("--context", context, "-n", namespace, "get", "secret", ref["name"], "-o", "json"))
    return base64.b64decode(data["data"][ref["key"]]).decode()


class Forward:
    """A kubectl port-forward to one pod; port is set once kubectl reports it."""

    def __init__(self, context, namespace, pod, uid, remote_port, restarts):
        self.uid, self.restarts, self.started, self.port = uid, restarts, time.time(), None
        self.proc = subprocess.Popen(
            ["kubectl", "--context", context, "-n", namespace, "port-forward", f"pod/{pod}", f":{remote_port}",
             "--address", "127.0.0.1"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        # kubectl logs each connection; draining keeps it from blocking
        with self.proc.stdout:
            for line in self.proc.stdout:
                m = FORWARDING.match(line)
                if m:
                    self.port = int(m.group(1))

    def broken(self):
        return self.proc.poll() is not None or (self.port is None and time.time() - self.started > TIMEOUT)

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(2)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
