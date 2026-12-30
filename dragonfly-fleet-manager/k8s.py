"""Read dragonfly-operator instances (CRD dragonflies.dragonflydb.io) through the local kubectl and kubeconfig."""

import base64
import hashlib
import json
import re
import subprocess
import threading
import time
from datetime import datetime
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
    nodes: dict  # node name -> {"labels", "ready", "status", "since"}
    pdbs: list
    operator_replicas: int | None  # None when no operator Deployment is found
    nhcs: list | None = None  # None when medik8s is not installed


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


NHC = "nodehealthchecks.remediation.medik8s.io"
TEMPLATE_KINDS = ("selfnoderemediationtemplates.self-node-remediation.medik8s.io",
                  "fenceagentsremediationtemplates.fence-agents-remediation.medik8s.io",
                  "machinedeletionremediationtemplates.machine-deletion-remediation.medik8s.io")
ABSENT = "doesn't have a resource type"
NHC_STATES = {"Enabled": "active", "Remediating": "active", "Paused": "paused", "Disabled": "disabled"}
STATE_TEXT = {"paused": "is paused", "disabled": "is disabled", "silent": "is not running (no Node Health Check operator)"}
STUCK = "the pod stays stuck until the node is fenced or tainted node.kubernetes.io/out-of-service"


def selects(selector, labels):
    """Kubernetes LabelSelector semantics; an empty selector selects all."""
    if any(labels.get(k) != v for k, v in (selector.get("matchLabels") or {}).items()):
        return False
    for e in selector.get("matchExpressions") or []:
        has, value = e["key"] in labels, labels.get(e["key"])
        if not {"In": has and value in (e.get("values") or []), "NotIn": value not in (e.get("values") or []),
                "Exists": has, "DoesNotExist": not has}[e["operator"]]:
            return False
    return True


def nhc_state(nhc):
    if nhc["spec"].get("pauseRequests"):
        return "paused"
    return NHC_STATES.get((nhc.get("status") or {}).get("phase"), "silent")


def covering(nhcs, labels):
    """NHCs whose selector matches, active ones first."""
    matching = [n for n in nhcs or [] if selects(n["spec"].get("selector") or {}, labels)]
    return sorted(matching, key=lambda n: nhc_state(n) != "active")


def seconds(duration):
    """Go duration such as 300s or 5m0s."""
    units = {"h": 3600, "m": 60, "s": 1, "ms": 0.001}
    return sum(float(n) * units[u] for n, u in re.findall(r"([\d.]+)(ms|h|m|s)", duration))


def span(s):
    s = int(s)
    return f"{s}s" if s < 60 else f"{s // 60}m" if s < 3600 else f"{s // 3600}h{s % 3600 // 60}m"


def check_remediation(f):
    nhcs = got(f.nhcs)
    if nhcs is None:
        return "warn", "medik8s NodeHealthCheck is not installed; pods on a failed node stay stuck until it is fenced"
    hosts = sorted({p["spec"]["nodeName"] for p in f.pods if p["spec"].get("nodeName")})
    if not hosts:
        return "unknown", "No pods scheduled"
    nodes, gaps, names = got(f.nodes), {}, set()
    for host in hosts:
        found = covering(nhcs, nodes.get(host, {}).get("labels", {}))
        if found and nhc_state(found[0]) == "active":
            names.add(found[0]["metadata"]["name"])
            continue
        reason = (f"NHC {found[0]['metadata']['name']} {STATE_TEXT[nhc_state(found[0])]} for" if found
                  else "No NodeHealthCheck covers")
        gaps.setdefault(reason, []).append(host)
    if gaps:
        return "warn", "; ".join(f"{reason} {', '.join(hs)}" for reason, hs in gaps.items())
    return "pass", f"NHC {', '.join(sorted(names))} covers {', '.join(hosts)}"


def node_down(pod, nodes, nhcs, now):
    """Why the pod's node is not Ready and what recovers it."""
    name = pod["spec"].get("nodeName")
    node = nodes.get(name) if isinstance(nodes, dict) else None
    if not node or node["ready"]:
        return None
    head = f"node {name} NotReady for {span(now - node['since'])}"
    if isinstance(nhcs, RuntimeError):
        return f"{head}; NodeHealthChecks unreadable: {nhcs}"
    found = covering(nhcs, node["labels"])
    if not found:
        return f"{head}; no NodeHealthCheck covers {name}; {STUCK}"
    nhc, nhc_name = found[0], found[0]["metadata"]["name"]
    if nhc_state(nhc) != "active":
        return f"{head}; NHC {nhc_name} {STATE_TEXT[nhc_state(nhc)]}; {STUCK}"
    if any(u["name"] == name for u in (nhc.get("status") or {}).get("unhealthyNodes") or []):
        return f"{head}; NHC {nhc_name} is remediating it"
    after = next((seconds(c["duration"]) for c in nhc["spec"].get("unhealthyConditions") or []
                  if c["type"] == "Ready" and c["status"] == node["status"]), None)
    if after is None:
        return f"{head}; NHC {nhc_name} has no condition for Ready={node['status']}"
    if now - node["since"] < after:
        return f"{head}; NHC {nhc_name} remediates after {span(after)}"
    return f"{head}; NHC {nhc_name} was due to remediate after {span(after)} but reports none; is its operator running?"


def selector_text(selector):
    parts = [f"{k}={v}" for k, v in (selector.get("matchLabels") or {}).items()]
    for e in selector.get("matchExpressions") or []:
        values = f" ({','.join(e.get('values') or [])})"
        parts.append({"In": f"{e['key']} in{values}", "NotIn": f"{e['key']} notin{values}",
                      "Exists": e["key"], "DoesNotExist": f"!{e['key']}"}[e["operator"]])
    return ", ".join(parts) or "all nodes"


def parse_selector(text):
    """kubectl-style: k=v, k in (a,b), k notin (a,b), k, !k."""
    labels, exprs = {}, []
    for part in (p.strip() for p in re.findall(r"[^,(]+(?:\([^)]*\))?", text)):
        if m := re.fullmatch(r"([\w./-]+)\s+(in|notin)\s*\(([^)]*)\)", part):
            values = [v.strip() for v in m[3].split(",") if v.strip()]
            exprs.append({"key": m[1], "operator": "In" if m[2] == "in" else "NotIn", "values": values})
        elif m := re.fullmatch(r"([\w./-]+)\s*=\s*([\w.-]*)", part):
            labels[m[1]] = m[2]
        elif m := re.fullmatch(r"!([\w./-]+)", part):
            exprs.append({"key": m[1], "operator": "DoesNotExist"})
        elif re.fullmatch(r"[\w./-]+", part):
            exprs.append({"key": part, "operator": "Exists"})
        elif part:
            raise ValueError(f"cannot read node selector part: {part}")
    if not labels and not exprs:
        raise ValueError("node selector is empty")
    return {k: v for k, v in (("matchLabels", labels), ("matchExpressions", exprs)) if v}


def nhc_manifest(name, selector, min_healthy, template, unhealthy_seconds):
    conditions = [{"type": "Ready", "status": s, "duration": f"{unhealthy_seconds}s"} for s in ("False", "Unknown")]
    return {"apiVersion": "remediation.medik8s.io/v1alpha1", "kind": "NodeHealthCheck", "metadata": {"name": name},
            "spec": {"selector": parse_selector(selector),
                     "minHealthy": int(min_healthy) if min_healthy.isdigit() else min_healthy,
                     "remediationTemplate": template, "unhealthyConditions": conditions}}


def nhc_form(spec):
    """NHC form values for editing a NodeHealthCheck."""
    durations = [seconds(c.get("duration") or "") for c in spec.get("unhealthyConditions") or []]
    selector = selector_text(spec.get("selector") or {})
    return {"selector": "" if selector == "all nodes" else selector, "min_healthy": str(spec.get("minHealthy", "")),
            "template": spec.get("remediationTemplate"), "unhealthy_seconds": int(min(durations)) if durations else None}


def patch_nhc(context, nhc, resource_version, *flags):
    """Change only the form's fields; resourceVersion refuses a stale edit."""
    spec = dict(nhc["spec"])
    # merge patch keeps unset keys, so null the absent half
    spec["selector"] = {k: spec["selector"].get(k) or None for k in ("matchLabels", "matchExpressions")}
    body = {"metadata": {"resourceVersion": resource_version}, "spec": spec}
    return kubectl("--context", context, "patch", NHC, nhc["metadata"]["name"], "--type", "merge",
                   "-p", json.dumps(body), *flags)


def delete_nhc(context, name):
    return kubectl("--context", context, "delete", NHC, name, "--wait=false")


def read_nhcs(context):
    try:
        return json.loads(kubectl("--context", context, "get", NHC, "-o", "json"))["items"]
    except RuntimeError as e:
        if ABSENT in str(e):
            return None
        raise


def read_templates(context):
    found = []
    for kind in TEMPLATE_KINDS:
        try:
            items = json.loads(kubectl("--context", context, "get", kind, "-A", "-o", "json"))["items"]
        except RuntimeError as e:
            if ABSENT in str(e):
                continue
            raise
        found += [{"apiVersion": t["apiVersion"], "kind": t["kind"], "name": t["metadata"]["name"],
                   "namespace": t["metadata"]["namespace"]} for t in items]
    return found


# OLM package -> (name prefix of its Deployment and DaemonSet, whether it runs node agents)
MEDIK8S = {"node-healthcheck-operator": ("node-healthcheck", False),
           "self-node-remediation": ("self-node-remediation", True)}
SUBSCRIPTION = "subscriptions.operators.coreos.com"
# own namespace: OLM's "operators" enforces baseline, and SNR agents are privileged
MEDIK8S_NAMESPACE = "medik8s"


def ready_counts(context, kind, desired, ready):
    """name -> (desired, ready) for every Deployment or DaemonSet."""
    rows = kubectl("--context", context, "get", kind, "-A", "--no-headers",
                   "-o", f"custom-columns=NAME:.metadata.name,DESIRED:{desired},READY:{ready}").split("\n")
    count = lambda v: int(v) if v.isdigit() else 0
    return {r.split()[0]: (count(r.split()[1]), count(r.split()[2])) for r in rows if len(r.split()) == 3}


def operator_state(prefix, has_agents, subscribed, deployments, daemonsets):
    """{state, detail}: running, degraded (agents not all ready), installing or missing."""
    controller = [ready for name, (_, ready) in deployments.items() if name.startswith(prefix)]
    if not any(controller):
        return {"state": "installing" if subscribed else "missing", "detail": None}
    agents = [counts for name, counts in daemonsets.items() if name.startswith(prefix)]
    if has_agents and not agents:
        return {"state": "installing", "detail": None}  # the controller creates them
    desired, ready = sum(d for d, _ in agents), sum(r for _, r in agents)
    if ready < desired:
        return {"state": "degraded", "detail": f"{ready} of {desired} node agents ready"}
    return {"state": "running", "detail": None}


def read_medik8s(context):
    """Each medik8s operator's state, and whether OLM is present."""
    deployments = ready_counts(context, "deployments", ".spec.replicas", ".status.readyReplicas")
    daemonsets = ready_counts(context, "daemonsets", ".status.desiredNumberScheduled", ".status.numberReady")
    try:
        subscribed = {s["spec"]["name"] for s in json.loads(
            kubectl("--context", context, "get", SUBSCRIPTION, "-A", "-o", "json"))["items"]}
        olm = True
    except RuntimeError as e:
        if ABSENT not in str(e):
            raise
        subscribed, olm = set(), False
    return {"olm": olm, "operators": {package: operator_state(prefix, agents, package in subscribed, deployments, daemonsets)
                                      for package, (prefix, agents) in MEDIK8S.items()}}


def medik8s_plan(context, operators):
    """Namespace, OperatorGroup and Subscriptions that install the missing operators, for kubectl apply."""
    k = ("--context", context, "-n", MEDIK8S_NAMESPACE)
    objects = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": MEDIK8S_NAMESPACE, "labels": {
        "pod-security.kubernetes.io/enforce": "privileged", "pod-security.kubernetes.io/warn": "privileged"}}}]
    groups = attempt(lambda: kubectl(*k, "get", "operatorgroups", "-o", "name").strip())
    if isinstance(groups, RuntimeError) or not groups:
        objects.append({"apiVersion": "operators.coreos.com/v1", "kind": "OperatorGroup",
                        "metadata": {"name": "medik8s", "namespace": MEDIK8S_NAMESPACE}})
    for package, op in operators.items():
        if op["state"] != "missing":
            continue
        found = [attempt(lambda ns=ns: json.loads(kubectl("--context", context, "-n", ns, "get", "packagemanifest",
                                                          package, "-o", "json")))
                 for ns in ("olm", "openshift-marketplace")]
        manifest = next((m for m in found if isinstance(m, dict)), None)
        if not manifest:
            raise ValueError(f"No OLM catalog in this cluster offers {package}")
        status = manifest["status"]
        objects.append({"apiVersion": "operators.coreos.com/v1alpha1", "kind": "Subscription",
                        "metadata": {"name": package, "namespace": MEDIK8S_NAMESPACE},
                        "spec": {"name": package, "channel": status["defaultChannel"], "installPlanApproval": "Automatic",
                                 "source": status["catalogSource"], "sourceNamespace": status["catalogSourceNamespace"]}})
    if not any(o["kind"] == "Subscription" for o in objects):
        raise ValueError("Both medik8s operators are already installed or installing")
    return objects


def apply(context, objects, *flags):
    """kubectl apply, so an existing namespace gains the labels."""
    doc = json.dumps({"apiVersion": "v1", "kind": "List", "items": objects})
    return kubectl("--context", context, "apply", *flags, "-f", "-", input=doc)


def remediation_view(nhcs, medik8s=None):
    """The per-context Node remediation panel."""
    ops = medik8s if isinstance(medik8s, dict) else {"olm": None, "operators": {}}
    if isinstance(nhcs, RuntimeError):
        return {"installed": None, "error": str(nhcs), "nhcs": [], **ops}
    if nhcs is None:
        return {"installed": False, "error": None, "nhcs": [], **ops}
    rows = []
    for n in nhcs:
        status, template = n.get("status") or {}, n["spec"].get("remediationTemplate") or {}
        rows.append({"name": n["metadata"]["name"], "state": nhc_state(n), "phase": status.get("phase"),
                     "healthy": status.get("healthyNodes"), "observed": status.get("observedNodes"),
                     "unhealthy": [u["name"] for u in status.get("unhealthyNodes") or []],
                     "selector": selector_text(n["spec"].get("selector") or {}), "min_healthy": n["spec"].get("minHealthy"),
                     "template": f"{template.get('kind')}/{template.get('name')}" if template else None,
                     "resource_version": n["metadata"].get("resourceVersion"), "form": nhc_form(n["spec"])})
    return {"installed": True, "error": None, "nhcs": rows, **ops}


NODE_DOWN_TAINTS = ("node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable")
DEFAULT_EVICT, FAST_EVICT = 300, 30  # Kubernetes default; the fix and preset


def evict_seconds(spec):
    """Pod eviction delay after node failure, or None for the default."""
    found = {t.get("key"): t.get("tolerationSeconds") for t in spec.get("tolerations") or []
             if t.get("key") in NODE_DOWN_TAINTS and t.get("effect") == "NoExecute"}
    return found.get(NODE_DOWN_TAINTS[0]) if len(found) == 2 and len(set(found.values())) == 1 else None


def with_evict(spec, seconds):
    """Tolerations with the node-down entries set, or removed for None."""
    keep = [t for t in spec.get("tolerations") or [] if t.get("key") not in NODE_DOWN_TAINTS]
    if seconds:
        keep += [{"key": k, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": seconds}
                 for k in NODE_DOWN_TAINTS]
    return keep


def check_eviction(f):
    s = evict_seconds(f.df["spec"])
    if s and s <= 60:
        return "pass", f"Pods on a failed node are evicted after {s}s"
    return "warn", (f"Pods on a failed node are evicted after {s or DEFAULT_EVICT}s"
                    f"{'' if s else ' (Kubernetes default)'}; a dead master fails over only then")


def fix_eviction(df):
    s = evict_seconds(df["spec"])
    return None if s and s <= 60 else {"tolerations": with_evict(df["spec"], FAST_EVICT)}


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
    Check("remediation", "Node remediation", check_remediation),
    Check("eviction", "Failed-node eviction", check_eviction, fix_eviction, True),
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


def node_facts(n):
    ready = next((c for c in n["status"].get("conditions", []) if c["type"] == "Ready"), {})
    since = ready.get("lastTransitionTime")
    addresses = {a["type"]: a["address"] for a in n["status"].get("addresses", [])}
    return {"labels": n["metadata"].get("labels") or {}, "ready": ready.get("status") == "True",
            "address": addresses.get("ExternalIP") or addresses.get("InternalIP"),
            "status": ready.get("status"), "since": since and datetime.fromisoformat(since.replace("Z", "+00:00")).timestamp()}


def read_nodes(context):
    items = json.loads(kubectl("--context", context, "get", "nodes", "-o", "json"))["items"]
    return {n["metadata"]["name"]: node_facts(n) for n in items}


def read_operator_replicas(context):
    rows = kubectl("--context", context, "get", "deployments", "-A", "--no-headers",
                   "-o", "custom-columns=NAME:.metadata.name,REPLICAS:.spec.replicas").split("\n")
    return next((int(r.split()[1]) for r in rows if r.startswith("dragonfly-operator")), None)


def member(p, down):
    meta = p["metadata"]
    return {"name": meta["name"], "uid": meta["uid"], "role": meta["labels"].get("role"), "ready": pod_ready(p),
            "ip": p["status"].get("podIP"), "node": p["spec"].get("nodeName"), "node_down": down}


def external(service, nodes):
    """Addresses outside the cluster that reach the Service's 6379, best first."""
    if not service or isinstance(nodes, RuntimeError):
        return []
    port = next((p for p in service["spec"].get("ports", []) if p.get("port") == 6379), {})
    balancers = [f"{i.get('ip') or i.get('hostname')}:6379"
                 for i in (service.get("status", {}).get("loadBalancer", {}).get("ingress") or [])]
    node_ports = [f"{n['address']}:{port['nodePort']}" for n in nodes.values()
                  if port.get("nodePort") and n["ready"] and n.get("address")]
    return balancers + sorted(node_ports)


def instances(scope, nhcs=None):
    dragonflies = get(scope, "dragonflies")
    pods = {}  # (namespace, dragonfly name) -> [pod object]
    for p in get(scope, "pods", "-l", "app.kubernetes.io/name=dragonfly"):
        pods.setdefault((p["metadata"]["namespace"], p["metadata"]["labels"].get("app")), []).append(p)
    nodes = attempt(lambda: read_nodes(scope["context"]))
    pdbs = attempt(lambda: get(scope, "poddisruptionbudgets"))
    operator = attempt(lambda: read_operator_replicas(scope["context"]))
    services = attempt(lambda: {(s["metadata"]["namespace"], s["metadata"]["name"]): s for s in get(scope, "services")})
    result = []
    for df in dragonflies:
        ns, name, spec = df["metadata"]["namespace"], df["metadata"]["name"], df["spec"]
        members = sorted((member(p, node_down(p, nodes, nhcs, time.time())) for p in pods.get((ns, name), [])),
                         key=lambda p: p["name"])
        ns_pdbs = pdbs if isinstance(pdbs, RuntimeError) else [b for b in pdbs if b["metadata"]["namespace"] == ns]
        service = (spec.get("serviceSpec") or {}).get("name") or name
        limit = ((spec.get("resources") or {}).get("limits") or {}).get("cpu")
        result.append({
            "namespace": ns, "name": name, "phase": df.get("status", {}).get("phase"),
            "replicas": spec.get("replicas"), "ready": sum(p["ready"] for p in members),
            "image": spec.get("image"), "service": f"{service}.{ns}.svc.cluster.local:6379",
            "service_type": (spec.get("serviceSpec") or {}).get("type") or "ClusterIP",
            "external": [] if isinstance(services, RuntimeError) else external(services.get((ns, service)), nodes),
            "master": next((p["name"] for p in members if p["role"] == "master"), None), "pods": members,
            "auth": (spec.get("authentication") or {}).get("passwordFromSecret"),
            "cpu_limit": limit and cpus(limit), "tiered_gb": tiered_gb(spec),
            "ha": ha_report(Facts(df, pods.get((ns, name), []), nodes, ns_pdbs, operator, nhcs)),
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
    if spec.evict_seconds:  # an explicit value wins over the preset
        df["tolerations"] = with_evict({}, spec.evict_seconds)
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
            "snapshot_cron": (spec.get("snapshot") or {}).get("cron"), "tiered_gb": tiered_gb(spec),
            "evict_seconds": evict_seconds(spec),
            "service_type": (spec.get("serviceSpec") or {}).get("type") or "ClusterIP"}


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
    if spec.evict_seconds != old["evict_seconds"]:
        df["tolerations"] = with_evict(current["spec"], spec.evict_seconds)
        differs("evict after (s)", old["evict_seconds"] or f"{DEFAULT_EVICT} (default)",
                spec.evict_seconds or f"{DEFAULT_EVICT} (default)", True)
    if spec.service_type != old["service_type"]:
        df["serviceSpec"] = {"type": spec.service_type}
        differs("service type", old["service_type"], spec.service_type, False)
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


DRILL_WRITE_SECONDS, DRILL_BUDGET, DRILL_CLEANUP = 10, 120, 600
PAUSE = {"writing": 0.05, "killed": 0.2, "failed": 1}  # seconds between steps


class Drill:
    """Failover drill state machine; io makes the cluster and Redis calls."""

    def __init__(self, io, clock, run):
        self.io, self.clock, self.run = io, clock, run
        self.started = self.entered = clock()
        self.state, self.log, self.acked, self.sent = "writing", [], [], 0
        self.new = self.downtime = self.lost = None
        self.next_resolve, self.cleanup_pending = 0, True
        self.old = io.master()  # (pod name, uid)
        if not self.old:
            self.fail("no ready master pod")
        elif not (role := self.confirmed(self.old[0])):
            self.fail(f"{self.old[0]} is labelled role=master but Dragonfly reports {self.last_role}; "
                      "try again once the operator settles")
        else:
            self.say(f"writing drill:{run}:* keys to master {self.old[0]} ({role})")

    @property
    def done(self):
        # a drill that wrote nothing has nothing to clean
        return self.state == "cleaned" or (self.state == "failed" and not (self.cleanup_pending and self.sent))

    def confirmed(self, pod):
        """Dragonfly's own role text if it is master, else None."""
        r = self.io.role(pod)
        self.last_role = f"role:{r['role']}" if r else "no role (unreachable)"
        return f"role:master, {r['replicas']} replicas" if r and r["role"] == "master" else None

    def say(self, line):
        self.log.append(f"{self.clock() - self.started:5.1f}s {line}")

    def enter(self, state, line):
        self.state, self.entered = state, self.clock()
        self.say(line)

    def fail(self, reason):
        self.enter("failed", f"failed: {reason}")

    def write(self, pod):
        self.sent += 1
        key = f"drill:{self.run}:{self.sent}"
        if self.io.write(pod, key):
            self.acked.append(key)
            return True
        return False

    def step(self):
        now = self.clock()
        if self.state == "writing":
            self.write(self.old[0])
            if now - self.entered >= DRILL_WRITE_SECONDS:
                if not (role := self.confirmed(self.old[0])):
                    return self.fail(f"{self.old[0]} stopped being master during the drill ({self.last_role}); nothing deleted")
                self.io.delete_pod(self.old[0])
                self.enter("killed", f"deleted master pod {self.old[0]} ({role}) after {len(self.acked)} acknowledged writes")
        elif self.state == "killed":
            if now - self.entered > DRILL_BUDGET:
                return self.fail(f"no master elected within {DRILL_BUDGET} s")
            if now >= self.next_resolve:
                self.next_resolve = now + 1
                m = self.io.master()
                self.new = m if m and m[1] != self.old[1] else None
            if self.new and self.write(self.new[0]):
                self.downtime = now - self.entered
                self.enter("recovered", f"master {self.old[0]} → {self.new[0]}, first write after {self.downtime:.1f} s")
        elif self.state == "recovered":
            self.lost = len(self.io.missing(self.new[0], self.acked))
            self.enter("verified", f"{self.lost} of {len(self.acked)} acknowledged keys lost")
        elif self.state == "verified":
            self.say(f"deleted {self.io.clean(self.new[0], f'drill:{self.run}:*')} drill keys")
            self.enter("cleaned", f"master {self.old[0]} → {self.new[0]}, first write after {self.downtime:.1f} s, "
                                  f"{self.lost} of {len(self.acked)} acknowledged keys lost")
        elif self.state == "failed" and self.cleanup_pending and self.sent:
            if now - self.entered > DRILL_CLEANUP:
                self.cleanup_pending = False
                return self.say(f"gave up cleaning; delete the drill:{self.run}:* keys by hand")
            m = self.io.master()
            if m and self.confirmed(m[0]):
                self.cleanup_pending = False
                self.say(f"deleted {self.io.clean(m[0], f'drill:{self.run}:*')} leftover drill keys from {m[0]}")
