"""Read dragonfly-operator instances (CRD dragonflies.dragonflydb.io) through the local kubectl and kubeconfig."""

import base64
import hashlib
import json
import re
import subprocess
import threading
import time
from typing import Callable, NamedTuple

TIMEOUT = 10
FORWARDING = re.compile(r"Forwarding from 127\.0\.0\.1:(\d+)")
IMAGE_REPO = "docker.dragonflydb.io/dragonflydb/dragonfly"
VERSION = r"v?\d[\w.-]*"


def kubectl(*args, input=None):
    try:
        r = subprocess.run(["kubectl", *args], input=input, capture_output=True, text=True, timeout=TIMEOUT)
    except FileNotFoundError:
        raise RuntimeError("kubectl not found in $PATH")
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"kubectl timed out after {TIMEOUT}s")
    if r.returncode != 0:
        err = r.stderr.strip() or f"kubectl exited {r.returncode}"
        if 'resource type "dragonflies"' in err or 'no matches for kind "Dragonfly"' in err:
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


def cpus(q):
    q = str(q)
    return int(q[:-1]) / 1000 if q.endswith("m") else float(q)


class Facts(NamedTuple):
    """HA check inputs; a failed read holds its error."""
    df: dict
    pods: list  # pod objects of this instance
    nodes: dict  # node name -> {"labels", "ready"}
    pdbs: list
    operator_replicas: int | None  # None when no operator Deployment is found


class Check(NamedTuple):
    id: str
    label: str
    test: Callable  # Facts -> (status, detail)
    fix: Callable | None = None  # df -> spec fragment, or None when met
    restarts: bool = False


HOSTNAME, ZONE = "kubernetes.io/hostname", "topology.kubernetes.io/zone"


def got(value):
    if isinstance(value, RuntimeError):
        raise value
    return value


def spreads(spec, key):
    """True when anti-affinity or spread constraints use this key."""
    anti = (spec.get("affinity") or {}).get("podAntiAffinity") or {}
    terms = anti.get("requiredDuringSchedulingIgnoredDuringExecution") or []
    terms += [t.get("podAffinityTerm") or {} for t in anti.get("preferredDuringSchedulingIgnoredDuringExecution") or []]
    terms += spec.get("topologySpreadConstraints") or []
    return any(t.get("topologyKey") == key for t in terms)


def check_replicas(f):
    n = f.df["spec"].get("replicas") or 1
    return ("pass", f"Replicas: {n}") if n >= 3 else ("warn", f"Replicas: {n}, needs 3 or more")


def check_distinct_nodes(f):
    by_node = {}
    for p in f.pods:
        if p["spec"].get("nodeName"):
            by_node.setdefault(p["spec"]["nodeName"], []).append(p["metadata"]["name"])
    shared = [f"{', '.join(sorted(pods))} share node {node}" for node, pods in sorted(by_node.items()) if len(pods) > 1]
    if shared:
        return "warn", "; ".join(shared)
    if not by_node:
        return "unknown", "No pods scheduled"
    nodes = got(f.nodes)
    down = [f"{', '.join(pods)} on NotReady node {node}" for node, pods in sorted(by_node.items())
            if not nodes.get(node, {}).get("ready")]
    if down:
        return "warn", "; ".join(down)
    return "pass", f"Pods on {len(by_node)} Ready nodes"


def check_anti_affinity(f):
    if spreads(f.df["spec"], HOSTNAME):
        return "pass", f"Spread on {HOSTNAME}"
    return "warn", f"No anti-affinity on {HOSTNAME}; the scheduler may put pods on one node"


def check_zone_spread(f):
    if not any(ZONE in n["labels"] for n in got(f.nodes).values()):
        return "unknown", f"No node has a {ZONE} label"
    if spreads(f.df["spec"], ZONE):
        return "pass", f"Spread on {ZONE}"
    return "warn", f"No spread on {ZONE}; one zone outage can take every pod"


def check_readiness_gate(f):
    if f.df["spec"].get("enableReplicationReadinessGate"):
        return "pass", "Replicas are Ready only after replication syncs"
    return "warn", "enableReplicationReadinessGate is off; a rollout can restart the master before replicas sync"


def check_pdb(f):
    labels = f.pods[0]["metadata"]["labels"] if f.pods else {"app": f.df["metadata"]["name"]}
    for pdb in got(f.pdbs):
        want = (pdb["spec"].get("selector") or {}).get("matchLabels") or {}
        if want and want.items() <= labels.items():
            limit = {k: v for k, v in pdb["spec"].items() if k in ("minAvailable", "maxUnavailable")}
            return "pass", f"PodDisruptionBudget {pdb['metadata']['name']}: " + ", ".join(f"{k} {v}" for k, v in limit.items())
    return "warn", "No PodDisruptionBudget selects these pods; a node drain can evict them all"


def check_snapshots(f):
    snap = f.df["spec"].get("snapshot") or {}
    durable = snap.get("persistentVolumeClaimSpec") or snap.get("existingPersistentVolumeClaimName") or snap.get("dir")
    if snap.get("cron") and durable:
        return "pass", f"Snapshots on cron {snap['cron']}"
    if not snap.get("cron"):
        return "warn", "No snapshot schedule; losing every pod loses all data"
    return "warn", "Snapshot schedule has no volume or dir to keep snapshots"


def check_pull_policy(f):
    policy = f.df["spec"].get("imagePullPolicy")
    if policy == "Always":
        return "warn", "imagePullPolicy Always; a registry outage turns a pod restart into an outage"
    return "pass", f"imagePullPolicy {policy or 'default'}"


def check_operator(f):
    n = got(f.operator_replicas)
    if n is None:
        return "unknown", "No dragonfly-operator Deployment found"
    return ("pass", f"Operator replicas: {n}") if n >= 2 else ("warn", f"Operator replicas: {n}, needs 2 or more")


def own_pods(df):
    return {"matchLabels": {"app": df["metadata"]["name"]}}


def fix_replicas(df):
    return None if (df["spec"].get("replicas") or 1) >= 3 else {"replicas": 3}


def fix_anti_affinity(df):
    if spreads(df["spec"], HOSTNAME):
        return None
    affinity = df["spec"].get("affinity") or {}
    anti = affinity.get("podAntiAffinity") or {}
    preferred = anti.get("preferredDuringSchedulingIgnoredDuringExecution") or []
    term = {"weight": 100, "podAffinityTerm": {"topologyKey": HOSTNAME, "labelSelector": own_pods(df)}}
    return {"affinity": {**affinity, "podAntiAffinity": {
        **anti, "preferredDuringSchedulingIgnoredDuringExecution": [*preferred, term]}}}


def fix_zone_spread(df):
    if spreads(df["spec"], ZONE):
        return None
    spread = {"maxSkew": 1, "topologyKey": ZONE, "whenUnsatisfiable": "ScheduleAnyway", "labelSelector": own_pods(df)}
    return {"topologySpreadConstraints": [*(df["spec"].get("topologySpreadConstraints") or []), spread]}


def fix_readiness_gate(df):
    return None if df["spec"].get("enableReplicationReadinessGate") else {"enableReplicationReadinessGate": True}


def fix_pull_policy(df):
    return {"imagePullPolicy": "IfNotPresent"} if df["spec"].get("imagePullPolicy") == "Always" else None


# every fix but replicas changes the pod template
HA_CHECKS = (
    Check("replicas", "Replicas", check_replicas, fix_replicas),
    Check("distinct_nodes", "Pods on distinct nodes", check_distinct_nodes),
    Check("anti_affinity", "Hostname anti-affinity", check_anti_affinity, fix_anti_affinity, True),
    Check("zone_spread", "Zone spread", check_zone_spread, fix_zone_spread, True),
    Check("readiness_gate", "Replication readiness gate", check_readiness_gate, fix_readiness_gate, True),
    Check("pdb", "PodDisruptionBudget", check_pdb),
    Check("snapshots", "Durable snapshots", check_snapshots),
    Check("pull_policy", "Image pull policy", check_pull_policy, fix_pull_policy, True),
    Check("operator", "Operator replicas", check_operator),
)
FIXES = tuple(c.id for c in HA_CHECKS if c.fix)


def brief(value):
    return json.dumps(value, separators=(",", ":")) if isinstance(value, (dict, list)) else value


def ha_fixes(df, ids):
    """Spec fragment and change rows for the chosen fixes."""
    fragment, rows = {}, []
    for c in HA_CHECKS:
        part = c.id in ids and c.fix and c.fix(df)
        for key, value in (part or {}).items():
            fragment[key] = value
            rows.append({"field": key, "old": brief(df["spec"].get(key)), "new": brief(value), "restarts": c.restarts})
    return fragment, rows


def ha_report(facts):
    report = []
    for c in HA_CHECKS:
        try:
            status, detail = c.test(facts)
        except RuntimeError as e:
            status, detail = "unknown", str(e)
        report.append({"id": c.id, "label": c.label, "status": status, "detail": detail, "fixable": bool(c.fix)})
    return report


def attempt(read):
    try:
        return read()
    except RuntimeError as e:
        return e


def read_nodes(context):
    items = json.loads(kubectl("--context", context, "get", "nodes", "-o", "json"))["items"]
    return {n["metadata"]["name"]: {"labels": n["metadata"].get("labels") or {}, "ready": pod_ready(n)} for n in items}


def read_operator_replicas(context):
    rows = kubectl("--context", context, "get", "deployments", "-A", "--no-headers",
                   "-o", "custom-columns=NAME:.metadata.name,REPLICAS:.spec.replicas").split("\n")
    return next((int(r.split()[1]) for r in rows if r.startswith("dragonfly-operator")), None)


def member(p):
    meta = p["metadata"]
    return {"name": meta["name"], "uid": meta["uid"], "role": meta["labels"].get("role"), "ready": pod_ready(p),
            "ip": p["status"].get("podIP"), "node": p["spec"].get("nodeName")}


def instances(scope):
    dragonflies = get(scope, "dragonflies")
    pods = {}  # (namespace, dragonfly name) -> [pod object]
    for p in get(scope, "pods", "-l", "app.kubernetes.io/name=dragonfly"):
        pods.setdefault((p["metadata"]["namespace"], p["metadata"]["labels"].get("app")), []).append(p)
    nodes = attempt(lambda: read_nodes(scope["context"]))
    pdbs = attempt(lambda: get(scope, "poddisruptionbudgets"))
    operator = attempt(lambda: read_operator_replicas(scope["context"]))
    result = []
    for df in dragonflies:
        ns, name, spec = df["metadata"]["namespace"], df["metadata"]["name"], df["spec"]
        members = sorted(map(member, pods.get((ns, name), [])), key=lambda p: p["name"])
        ns_pdbs = pdbs if isinstance(pdbs, RuntimeError) else [b for b in pdbs if b["metadata"]["namespace"] == ns]
        service = (spec.get("serviceSpec") or {}).get("name") or name
        limit = ((spec.get("resources") or {}).get("limits") or {}).get("cpu")
        result.append({
            "namespace": ns, "name": name, "phase": df.get("status", {}).get("phase"),
            "replicas": spec.get("replicas"), "ready": sum(p["ready"] for p in members),
            "image": spec.get("image"), "service": f"{service}.{ns}.svc.cluster.local:6379",
            "master": next((p["name"] for p in members if p["role"] == "master"), None), "pods": members,
            "auth": (spec.get("authentication") or {}).get("passwordFromSecret"),
            "cpu_limit": limit and cpus(limit), "tiered_gb": tiered_gb(spec),
            "ha": ha_report(Facts(df, pods.get((ns, name), []), nodes, ns_pdbs, operator)),
        })
    return sorted(result, key=lambda i: (i["namespace"], i["name"]))


def secret(context, namespace, ref):
    data = json.loads(kubectl("--context", context, "-n", namespace, "get", "secret", ref["name"], "-o", "json"))
    return base64.b64decode(data["data"][ref["key"]]).decode()


MEMORY_UNITS = {"": 1, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40}


def gib(q):
    m = re.fullmatch(r"([\d.]+)([A-Za-z]*)", str(q))
    if not m or m[2] not in MEMORY_UNITS:
        raise ValueError(f"cannot read memory quantity {q}")
    return float(m[1]) * MEMORY_UNITS[m[2]] / 2**30


def quantity(x):
    return str(int(x) if x.is_integer() else x)


def image(version):
    return version and f"{IMAGE_REPO}:{version}" or None


def resources(cpus, memory_gb):
    """Request and limit set together, as create does; None for no limits."""
    limits = {**({"cpu": quantity(cpus)} if cpus else {}),
              **({"memory": quantity(memory_gb) + "Gi"} if memory_gb else {})}
    return {"requests": limits, "limits": limits} if limits else None


def manifest(spec, mask=False):
    """Secret (when a password is set), then Dragonfly, for a CreateSpec."""
    meta = {"name": spec.name, "namespace": spec.namespace}
    objects, df = [], {"replicas": spec.instances, "podManagementPolicy": spec.pod_policy,
                       "imagePullPolicy": spec.pull_policy}
    if spec.version:
        df["image"] = image(spec.version)
    if spec.cpus or spec.memory_gb:
        df["resources"] = resources(spec.cpus, spec.memory_gb)
    if spec.password:
        secret = f"{spec.name}-password"
        objects.append({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
                        "metadata": {**meta, "name": secret},
                        "stringData": {"password": "***" if mask else spec.password}})
        df["authentication"] = {"passwordFromSecret": {"name": secret, "key": "password"}}
    if spec.snapshot_cron or spec.snapshot_gb:
        df["snapshot"] = {}
        if spec.snapshot_cron:
            df["snapshot"]["cron"] = spec.snapshot_cron
        if spec.snapshot_gb:
            df["snapshot"]["persistentVolumeClaimSpec"] = {
                "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": f"{spec.snapshot_gb}Gi"}}}
    if spec.ha_preset:
        df.update(ha_fixes({"metadata": meta, "spec": df}, FIXES)[0])
    if spec.tiered_gb:
        df["tiering"] = {"persistentVolumeClaimSpec": {
            "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": f"{spec.tiered_gb}Gi"}}}}
        # unset, Dragonfly sizes the file from the node's whole disk
        df["args"] = [f"--tiered_max_file_size={spec.tiered_gb}G"]
    if spec.service_type != "ClusterIP":
        df["serviceSpec"] = {"type": spec.service_type}
    objects.append({"apiVersion": "dragonflydb.io/v1alpha1", "kind": "Dragonfly", "metadata": meta, "spec": df})
    return objects


def create(context, objects, *flags):
    """Uses create, not apply, so existing names fail."""
    doc = json.dumps({"apiVersion": "v1", "kind": "List", "items": objects})
    return kubectl("--context", context, "create", *flags, "-f", "-", input=doc)


def preview(context, masked):
    """YAML of masked objects, plus the server dry-run error."""
    text = ""
    try:
        text = create(context, masked, "--dry-run=client", "-o", "yaml")
        create(context, masked, "--dry-run=server")
        return {"yaml": text, "error": None}
    except RuntimeError as e:
        return {"yaml": text, "error": str(e)}


def dragonfly(context, namespace, name):
    return json.loads(kubectl("--context", context, "-n", namespace, "get", "dragonfly", name, "-o", "json"))


def app_secret(df):
    """The password Secret's name when it is the one create made."""
    name = f"{df['metadata']['name']}-password"
    ref = (df["spec"].get("authentication") or {}).get("passwordFromSecret") or {}
    return name if ref.get("name") == name else None


def tiered_gb(spec):
    storage = (((spec.get("tiering") or {}).get("persistentVolumeClaimSpec") or {})
               .get("resources") or {}).get("requests", {}).get("storage")
    return storage and gib(storage)


def fields(df):
    """The editable fields of a live Dragonfly, as the form shows them."""
    spec = df["spec"]
    limits = (spec.get("resources") or {}).get("limits") or {}
    current = spec.get("image") or ""
    repo, _, tag = current.rpartition(":")
    version = tag if repo == IMAGE_REPO and re.fullmatch(VERSION, tag) else ""
    return {"instances": spec.get("replicas"), "version": version,
            "custom_image": current if current and not version else None,
            "cpus": cpus(limits["cpu"]) if "cpu" in limits else None,
            "memory_gb": gib(limits["memory"]) if "memory" in limits else None,
            "snapshot_cron": (spec.get("snapshot") or {}).get("cron"), "tiered_gb": tiered_gb(spec)}


def spec_hash(df):
    return hashlib.sha256(json.dumps(df["spec"], sort_keys=True).encode()).hexdigest()


def change(current, spec):
    """JSON merge patch of the fields spec changes, and rows describing them."""
    if spec_hash(current) != spec.spec_hash:
        raise ValueError("The instance changed since you previewed it; reopen Edit")
    old, df, changes = fields(current), {}, []

    def differs(field, was, now, restarts):
        changes.append({"field": field, "old": was, "new": now, "restarts": restarts})

    if spec.instances != old["instances"]:
        df["replicas"] = spec.instances
        differs("replicas", old["instances"], spec.instances, False)
    if spec.version != old["version"]:
        df["image"] = image(spec.version)
        differs("image", current["spec"].get("image"), df["image"], True)
    if (spec.cpus, spec.memory_gb) != (old["cpus"], old["memory_gb"]):
        df["resources"] = resources(spec.cpus, spec.memory_gb)
        for field, key in (("cpus", "cpus"), ("memory (GB)", "memory_gb")):
            if getattr(spec, key) != old[key]:
                differs(field, old[key], getattr(spec, key), True)
    if spec.snapshot_cron != old["snapshot_cron"]:
        snapshot = current["spec"].get("snapshot") or {}
        # the operator refuses a cron with nowhere to write
        if spec.snapshot_cron and not any(snapshot.get(k) for k in (
                "persistentVolumeClaimSpec", "existingPersistentVolumeClaimName", "dir")):
            raise ValueError("Snapshot schedule needs a snapshot volume, which is set at creation")
        # null removes cron and keeps the volume spec
        df["snapshot"] = {"cron": spec.snapshot_cron}
        differs("snapshot cron", old["snapshot_cron"], spec.snapshot_cron, True)
    fragment, rows = ha_fixes(current, spec.fixes)
    for row in rows:
        if row["field"] not in df:  # an edited field wins over its fix
            df[row["field"]] = fragment[row["field"]]
            changes.append(row)
    # guards the window between this read and the patch
    return {"metadata": {"resourceVersion": current["metadata"]["resourceVersion"]}, "spec": df}, changes


def patch(context, namespace, name, body, *flags):
    return kubectl("--context", context, "-n", namespace, "patch", "dragonfly", name,
                   "--type", "merge", "-p", json.dumps(body), *flags)


def delete(context, namespace, name, secret, volumes):
    where = ("--context", context, "-n", namespace)
    own = app_secret(dragonfly(context, namespace, name))
    output = kubectl(*where, "delete", "dragonfly", name)
    if secret and own:
        output += kubectl(*where, "delete", "secret", own)
    if volumes:
        # PVCs outlive their pods briefly; waiting would time out
        output += kubectl(*where, "delete", "pvc", "-l", f"app={name}", "--wait=false")
    return output


class Forward:
    """A kubectl port-forward to one pod; port is set once kubectl reports it."""

    def __init__(self, context, namespace, pod, uid, remote_port, restarts, error=None):
        self.uid, self.restarts, self.started, self.port = uid, restarts, time.time(), None
        self.previous, self.last = error, None
        self.proc = subprocess.Popen(
            ["kubectl", "--context", context, "-n", namespace, "port-forward", f"pod/{pod}", f":{remote_port}",
             "--address", "127.0.0.1"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        # kubectl logs each connection; draining keeps it from blocking
        with self.proc.stdout:
            for line in self.proc.stdout:
                m = FORWARDING.match(line)
                if m:
                    self.port = int(m.group(1))
                elif line.strip() and not line.startswith(("Forwarding from", "Handling connection")):
                    self.last = line.strip()

    def error(self):
        """Why this forward failed, else the previous one's until a port is up."""
        if self.broken():
            code = self.proc.poll()
            if code is not None:
                self.reader.join(1)  # read kubectl's final lines
            return self.last or (f"kubectl exited {code}" if code is not None else f"no port after {TIMEOUT}s")
        return None if self.port else self.previous

    def broken(self):
        return self.proc.poll() is not None or (self.port is None and time.time() - self.started > TIMEOUT)

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(2)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
