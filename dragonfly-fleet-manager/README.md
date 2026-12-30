**This application is provided as an example and demonstration for users wishing to monitor and deploy multiple Dragonfly instances.  It is NOT SUPPORTED by the core Dragonfly team but will continue to be updated and enriched by the field team on a BEST EFFORT basis so that it can be useful to Dragonfly users.**

![Dragonfly Fleet Manager home page](images/2026-12-29-home.png)

# Dragonfly Fleet Manager

Dragonfly Fleet Manager is a web UI for managing a fleet of Dragonfly instances, whether standalone or part of a cluster. On Linux it can start native processes; on any platform it can run containers with podman or Docker (assuming the engine is installed). It can also install Dragonfly on remote VMs over ssh.

# Python Environment Setup
This project uses [uv](https://docs.astral.sh/uv/). Install it once:

```
curl -LsSf https://astral.sh/uv/install.sh | sh
```

On windows:

```
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

`uv run` creates the `.venv` and installs dependencies from `pyproject.toml` / `uv.lock` automatically; no activation needed.

## start the program using default listen port of 8080:

```
uv run app.py
```

## specify a listen port for this webapp:

```
uv run app.py --bottle_listen_port 8011
```

## pages

The home page, http://localhost:8080/ by default, links to two pages. "Manage Kubernetes →" opens `/k8s` for Dragonfly instances run by the dragonfly-operator. "Manage Other →" opens `/other` for everything else: local processes, containers, remote VMs over ssh, and existing instances you add. Each link shows a live summary, such as `1 context watched · 1 instance · 3 of 3 pods ready` or `2 instances · 1 up · 1 down`, with problems in amber. The home page also shows the fleet's total vCPU (see "Kubernetes (dragonfly-operator)" below). Each page's "← Fleet" link returns to the home page. The sections below up to "Kubernetes (dragonfly-operator)" describe the Other page.

![Other page with a master and a replica container](images/2026-12-29-other.png)

## cluster mode

"＋ Add node" opens one form whose "Where" choice (local process, container, remote VM over ssh, existing node, or discover on VM) decides which fields it shows. For a local process, container or remote VM it has a "Cluster mode" checkbox, unchecked by default. Unchecked, the instance runs standalone and accepts reads and writes as soon as it starts. Checked, it starts with `--cluster_mode=yes` and rejects key commands (`ERR Cluster is not yet configured`) until it receives a cluster config: use "Init Cluster" on the first node, then "Attach Node" and "Move Slots" to add more. These actions live in the "Cluster" section, which appears only while a reachable node runs with cluster mode on (`--cluster_mode=yes` or `emulated`), and they pick nodes from that list. Connect to a cluster with `redis-cli -c` so it follows `MOVED` redirects. Remote VM nodes remember their mode, so "Start" brings them back up the same way.

The "Cluster" section's table shows the result of `CLUSTER SHARDS` from the first node in the node list that answers it, and names that node. Only nodes started with `--cluster_mode=yes` or `--cluster_mode=emulated` answer, so the section is hidden until one of them is reachable. An emulated node reports itself as a one-shard cluster made of itself and its replication upstream, so the table can show a replication pair that is not a cluster.

## containers

"＋ Add node" with "Where" set to container runs Dragonfly in a container. "Engine" picks the program that runs it: podman (the default) or docker.

"Connection" says where the engine runs the container. For podman it is the name of a podman connection, as listed by `podman system connection list`. For docker it is the name of a docker context, as listed by `docker context ls`. Leave it blank to use the engine's default, which on a Mac is the local podman machine or Docker Desktop.

The container publishes its port with `-p <port>:<port>`. Rootful Docker on Linux publishes such ports on all network interfaces and bypasses host firewall rules such as ufw, so set a password on a container that other machines can reach.

The container form sets the number of Dragonfly threads with its "Threads" field (`--proactor_threads`, default 2). Each thread needs 256MB of "MaxMem", so 1GB allows at most 4 threads; the app refuses a combination that Dragonfly would not start with.

## passwords

"＋ Add node" has a "Password" field. When set, a new instance starts with `--requirepass=<password>`. For a node that is already running, set "Where" to existing node and enter its password; adding a listed node again replaces its password, and leaving the field blank clears it. The app uses each node's password for every connection it makes, and passes it as `masterauth` to nodes that replicate from it. Passwords cannot contain spaces.

Passwords are stored in plain text in `nodes.json`. On remote VMs the password is part of the systemd unit, which is readable only by root. It is also visible to anyone who can list processes on the host running the instance. Commands shown in the output log (the drawer at the bottom of the page) display it as `***`. The cluster actions ("Init Cluster", "Attach Node", "Move Slots") do not support passwords.

## installing on remote VMs

"＋ Add node" with "Where" set to remote VM runs over `ssh` from the machine running this app, installs the dragonfly release binary to `/usr/local/bin`, and runs each port as a systemd service named `dragonfly-<port>`. Re-running it is safe: it skips the download when the version is already installed and restarts only when something changed.

Each VM needs:
- Linux with systemd, on x86_64 or aarch64
- key-based ssh access that works non-interactively (`ssh <target> true` must not prompt); hosts in `~/.ssh/config` can be used by alias, or give the path to a private key (e.g. an AWS `.pem`) in the "SSH private key" field; the key must not be readable by others (`chmod 600`)
- passwordless sudo for the ssh user
- outbound HTTPS to github.com, and the dragonfly port reachable from this machine and from the other nodes

## instance metrics

Every 5 seconds the app reads `INFO` from each node and keeps the last 5 minutes per node in memory. "Instance Metrics" shows memory used (% of maxmemory), CPU, ops/sec, hit ratio, evictions/sec, clients and blocked clients, each with a sparkline. A value past its threshold turns amber. Edit the thresholds under "Warning thresholds"; they are saved to `thresholds.json` and apply to all nodes. Leave a field blank to turn that warning off.

Click a node's metrics card to open a new tab with a broader set of metrics for that node, modeled on the dragonfly-operator [Grafana dashboard](https://github.com/dragonflydb/dragonfly-operator/blob/main/monitoring/grafana-dashboard.json): uptime, role, commands/sec, memory used and max, network input and output, keys and expiring keys, new connections/sec, hits and misses/sec, expired keys/sec, and replication lag.

## why a node is down

When a node started by this app stops answering, the app asks its runtime why. It shows the answer as one red line under the node in the node list, in its drawer, on its metrics card, and on its detail page. The line names its source, for example "podman: OOM killed (exit 137) at 13:22". Hover the line for the last log lines or the raw error. The app checks when the node goes down and every 60 seconds after, without slowing the 5-second poll, and each check times out after 15 seconds. The line clears when the node answers again.

- Local processes ("process:") show the exit code or the signal, for example "killed by SIGKILL", or that the process runs but its port does not answer.
- Containers ("podman:" or "docker:") read `inspect`: crashed with its exit code, OOM killed, stopped, running but not answering, or "container <name> not found". Hover shows the last 20 log lines. An OOM kill shows only in `inspect`, not in the logs.
- Remote VMs ("systemd:") read `systemctl show dragonfly-<port>` over one ssh call, for example "failed (signal KILL)". Hover shows the last 20 journal lines, read with `sudo -n journalctl`, so it uses the passwordless sudo that installs already need. If sudo refuses, the line still shows the systemd state and hover shows the sudo error. When ssh itself fails, the line reads "ssh: host unreachable" with ssh's error.

Nodes added as existing or discovered nodes get no check and keep the INFO error.

## replication

Click a node in the node list to open its drawer. The drawer shows the node's `INFO` summary, a link to its detail page, the actions that apply to it (BGSAVE, Prune, Promote, Start, Stop, Uninstall, Forget), and, for a running node, the replication controls:
- **Replicate**: pick the node to replicate from. The replica discards its own data and copies the upstream's. The upstream can be a master, or a replica started with "Cascading replication" to form a chain (A → B → C).
- **Promote**: shown on a replica. Stops it replicating and makes it a master again; it keeps the data it has.

"Cascading replication", under "Advanced" in "＋ Add node", adds `--experimental_cascaded_partial_sync=true`, which Dragonfly requires on any replica that other nodes replicate from. The flag is experimental. It is set at startup, so a node needs it before it can serve as a middle link in a chain.

The replica connects to its upstream itself, using the upstream's address from the node list. If that address only works from this machine (for example `localhost` when the replica runs in a container or on another VM), enter the address the replica can reach in "Upstream address as the replica sees it".

"Replicate from" also lists each watched Kubernetes instance, as "Kubernetes: context / namespace/name". The node then replicates from the instance's client Service, which always points at the current master, so the node follows the instance through a failover. In testing, a node replicating through a NodePort stayed linked while the operator promoted a new master, and received writes made after the failover. The node must reach the Service from outside the cluster, so the instance needs Service type NodePort or LoadBalancer (set it in "Edit"). The address field suggests the load balancer's address, or a Ready node's address and the node port. The Kubernetes page shows the same address as "outside:" on the instance. Enter another address if the suggested one is not reachable from the node. If the instance has a password, the app reads it from the instance's Secret and gives it to the node as `masterauth`. The replication map shows the instance as the node's upstream and links to the Kubernetes page.

A Kubernetes instance cannot replicate from a node here: the dragonfly-operator returns its master pod to master on the next pod event.

When a VM restarts with a new IP, use "Change host address" on the Other page. It moves every node on the old address to the new one, then offers to repoint the replicas that followed the old address (each does a full resync). The app records each replica's upstream in `nodes.json`, so it still finds a replica that was down at the time, or that restarted and came back as a master (Dragonfly does not keep `REPLICAOF` across a restart). Promote clears the record.

A node's detail page has a "Replication map" under its metrics. It draws the replication tree from the topmost upstream through every replica in the chain, and outlines the page's node in blue. Each box shows the node's role and its link to its upstream, and links to that node's detail page. An amber border marks a link that is not up. A dashed box marks an upstream that the app does not poll, or replicas that a master reports but the node list does not include. The map is built from the latest poll, so a replica that is down drops out until it answers again.

Each node in the node list shows its role: "replica of host:port", or "master · N replicas" for a master with replicas. A node's detail page includes a "Replication lag" tile and a "Replication" panel, both read from `INFO REPLICATION`:
- On a replica: the upstream, link status, seconds since last contact with the upstream, whether a full sync is in progress, the replication offset, replicated writes/sec, when the offset last moved, and reconnects (partial syncs / attempts). The lag tile charts the seconds since last contact, and the "Replication offset" and "Replicated writes/sec" tiles chart the offset and its rate.
- On a master: each connected replica with its state and lag. The lag tile charts the largest lag.

A replica that other nodes replicate from does not list those replicas in its own `INFO`, so lag for the later links in a chain appears only on each replica's own page. Dragonfly does not report how many bytes a replica is behind, so lag is measured in seconds.

A replica's offset (`slave_repl_offset`) counts the writes it has applied, so it only means something when compared across samples. The replica's detail page compares the samples from its 5-minute history:
- **Rate**: "Replicated writes/sec" is the change in offset between polls divided by the time between them.
- **Stall**: the offset stays still when the upstream takes no writes. If the link is up and the offset has not moved for 60 seconds, the page checks the upstream's "Writes/sec" (from `keyspace_mutations`) over that time. It warns that replication has stalled if the upstream took writes, and stays quiet if it took none. When the upstream is not in the node list under the address the replica uses, the page cannot tell, so it warns that replication has stalled if the upstream is taking writes. The link can stay `up` while the upstream is frozen, so link status alone does not reveal a stall.
- **Full resync**: if the offset goes backwards, the replica reconnected and probably did a full resync; this happens, for example, when the upstream restarts. The page warns how long ago it happened.
- **Reconnects**: when `psync_attempts` exceeds `psync_successes`, the page warns how many reconnects fell back to a full sync instead of resuming with a partial sync.

A restarted replica resumes at its upstream's offset and resets its reconnect counts, so its "Uptime" tile is the place to spot a replica restart. On a master, the offset tiles show "–" because masters do not report an offset.

## connection badges

Each node in the node list, and each Kubernetes context's API server, shows how this app reaches it. "LAN" means a private address. An amber "WAN" means a public address, so expect latency and dropped connections. An amber "tunnel" means a loopback port held by an `ssh` process, such as `ssh -L`, so metrics stop when the tunnel drops. Other loopback addresses show no badge. Hover over a badge to see the address or the listening process. The app checks each address once a minute.

## Kubernetes (dragonfly-operator)

![Kubernetes page with an instance's HA checks, pod metrics and node remediation](images/2026-12-29-kubernetes.png)

"Manage Kubernetes →" on the home page opens a page that lists the Dragonfly instances managed by the [dragonfly-operator](https://github.com/dragonflydb/dragonfly-operator), that is, the resources of kind `Dragonfly` (`dragonflies.dragonflydb.io`). Pick a kube context, a namespace (blank means `default`, `*` means all namespaces), and click "Add". The app saves the watched contexts to `k8s.json` and refreshes them every 5 seconds.

Each instance shows its namespace, phase, ready pods out of `spec.replicas` (one master plus replicas), image, and the client Service address. Click an instance to see its pods with their role, readiness, IP and Kubernetes node. If a context cannot be read, its section shows the error and the other contexts still load.

Each instance also shows an "HA n/m" badge: n of the m checks below pass, green when none warns and amber when any does. The instance's drawer lists every check with ✓ (pass), ! (warn) or ? (unknown) and what it found. A check is unknown when the app cannot read what it needs, for example when the context may not list PodDisruptionBudgets, and an unknown check does not count in m. The checks cover the baseline of the Dragonfly HA field guide, not data loss during an unplanned failover:
- **Replicas**: 3 or more pods.
- **Pods on distinct nodes**: no two pods share a node, and none runs on a NotReady node.
- **Hostname anti-affinity**: `spec.affinity` or `spec.topologySpreadConstraints` spreads pods on `kubernetes.io/hostname`.
- **Zone spread**: the same on `topology.kubernetes.io/zone`. Unknown when no node has a zone label.
- **Replication readiness gate**: `spec.enableReplicationReadinessGate` is on, so a rollout waits for replicas to sync before it restarts the master.
- **PodDisruptionBudget**: a PodDisruptionBudget selects the pods. The operator creates one with `maxUnavailable: 1` by default.
- **Durable snapshots**: `spec.snapshot.cron` is set, with a snapshot volume or `dir`.
- **Image pull policy**: not `Always`, because then a registry outage turns a pod restart into an outage.
- **Operator replicas**: the `dragonfly-operator` Deployment runs 2 or more replicas.
- **Failed-node eviction**: pods leave a failed node within 60 seconds. Kubernetes waits 300 seconds by default before it evicts pods from a node that stops reporting, and the operator fails a dead master over only then.
- **Node remediation**: every node running the instance's pods is selected by a medik8s NodeHealthCheck whose phase is `Enabled` or `Remediating`. It warns and names the uncovered nodes, names an NHC that is paused, disabled or not running (it has no status because no Node Health Check operator picked it up), and warns when medik8s is not installed.

Six checks can be fixed from the drawer: Replicas (sets 3), Hostname anti-affinity (adds a preferred `podAntiAffinity` term on `kubernetes.io/hostname` selecting `app=<name>`), Zone spread (adds a `topologySpreadConstraints` entry on the zone with `maxSkew: 1` and `ScheduleAnyway`), Replication readiness gate (sets it on) Image pull policy (sets `IfNotPresent`) and Failed-node eviction (sets "Evict after" to 30 seconds). Existing affinity terms and spread constraints are kept. Each fixable warning has a "Fix" button, and "Fix all" appears when there are two or more. Both open "Edit" with the fixes listed and run its preview, so a fix gets the same server-side dry run, the same `field: old → new` rows and the same refusal if the instance changed since the preview. Click "clear" to drop the fixes and edit as usual. If you also change Instances, your value wins over the Replicas fix. Snapshots and operator replicas have no fix: snapshots need a volume, which is set at creation, and the operator is installed outside this app.

Under each watched context, a "Node remediation" panel shows whether [medik8s](https://github.com/medik8s/node-healthcheck-operator) is installed, and lists each NodeHealthCheck (NHC) with its phase, its healthy and observed node counts, its node selector, `minHealthy`, remediation template, and the nodes it is remediating now. When the cluster has no NHC CRD, the panel says so. The panel also shows the state of the Node Health Check and Self Node Remediation operators: running, installing, missing, or degraded when some of Self Node Remediation's node agents are not ready.

When either operator is missing and the cluster has [OLM](https://olm.operatorframework.io/) (OpenShift and OKD include it), an "Install…" button previews the objects that install the missing ones. They are the `medik8s` namespace, an OperatorGroup and one OLM Subscription per operator, each on its catalog's default channel with automatic upgrades. "Install" applies them, and the panel shows the operators move from installing to running. The operators get their own namespace, labelled to allow privileged pods, because Self Node Remediation runs a privileged agent on every node and reboots a node it finds unhealthy. OLM's own `operators` namespace enforces the baseline pod security level, which refuses those agents. Self Node Remediation then creates the `self-node-remediation-automatic-strategy-template` remediation template that a NodeHealthCheck can use. On a cluster without OLM, the panel links to the OLM install guide instead: installing OLM is a cluster-wide decision, so Fleet Manager leaves it to you. Install a different remediation operator, such as Fence Agents Remediation, yourself. In testing on a kind cluster with OLM v0.46.0, both operators were running about 30 seconds after "Install", and Self Node Remediation's 4 node agents were ready about a minute later. The NodeHealthCheck changed from not running to Enabled. The OpenShift path is untested. Without remediation, a pod on a failed node stays stuck, because a StatefulSet never starts a second copy of a pod until the node is fenced or tainted `node.kubernetes.io/out-of-service`.

"＋ NodeHealthCheck", on the panel or under "＋ Create instance", creates an NHC. Its fields are Context, Name, Node selector (kubectl style: `k=v`, `k in (a,b)`, `k notin (a,b)`, `k` or `!k`; the default lists the nodes running Dragonfly pods now, so new nodes need a label selector or a later edit), Min healthy (default `51%`, and `0%` is refused because remediation could then act on every selected node at once), Template (the SelfNodeRemediationTemplate, FenceAgentsRemediationTemplate and MachineDeletionRemediationTemplate objects found in the cluster), and Unhealthy for (default 300 seconds, used for both `Ready=False` and `Ready=Unknown`). "Preview" shows the YAML and runs a server-side dry run, and "Create" is enabled only after a clean preview.

Each NHC in the panel has "Edit" and "Delete" buttons. "Edit" opens the same form with the NHC's current values. Its name and context are fixed. "Preview" shows the NHC as it would be saved, and "Save" changes only the form's fields, so settings such as `pauseRequests` stay. If someone changes the NHC after you click "Edit", "Save" refuses and asks you to start again. "Delete" asks you to type the NHC's name. After a delete, the nodes the NHC covered are no longer remediated.

When a pod's node is not Ready, the pod's red line explains it, for example `node dfly-ha-worker2 NotReady for 1m; NHC dragonfly-nodes remediates after 5m`. Other endings are `NHC <name> is remediating it`, `NHC <name> was due to remediate after 5m but reports none; is its operator running?`, `NHC <name> is paused; the pod stays stuck until the node is fenced or tainted node.kubernetes.io/out-of-service`, and `no NodeHealthCheck covers <node>; the pod stays stuck until …`. In testing, a stopped worker left its master pod `Ready` for 5 minutes, until Kubernetes evicted it. Only then did the operator promote a replica, so writes stopped for about 5.5 minutes. Remediation does not shorten that window, and it recovers the node and the stuck pod afterwards. "Evict after (s)" does shorten it: at 30 seconds, the same test stopped writes for 78 seconds (about 40 seconds for Kubernetes to mark the node NotReady, 30 seconds to evict, then the promotion) and lost no acknowledged writes.

Every fix but Replicas changes the pod template, so the preview marks its row "(restarts pods)" and the operator rolls the pods one at a time, replicas first, and then fails the master over to an updated replica. With the readiness gate on, the operator waits for a restarted replica to finish syncing before it moves on. In testing, turning the gate on under a constant write load gave 1 second of refused connections at the master handover and lost no acknowledged writes. The operator rolls only an instance that has a healthy pod. If no pod ever started, for example because `imagePullPolicy: Always` cannot reach the registry, a fix is saved but the stuck pod keeps its old settings until you delete it with `kubectl delete pod <name>`.

Each pod also shows live metrics, the same set as a node's card on the Other page, with sparklines and the same warning thresholds. "SSD used" is the share of the pod's SSD volume in use, and shows "–" for an instance without one. Click a pod's card, or its "Details ↗" link, to open the same detail page as a node in the node list, in a new tab. The app reaches each pod with `kubectl port-forward` to the Dragonfly admin port 9999, which the operator runs without TLS. The forward goes through the cluster's API server, so the context's connection badge applies to it too. If a forward drops or the pod is recreated, the app restarts the forward and keeps the pod's 5-minute history. The pod shows an amber "reconnecting" badge until the forward is back. A pod that is down or not forwarded shows why in one red line under its name, prefixed by the source: "port-forward:" for kubectl's error, "Secret <name>:" when the password Secret can't be read, or "INFO:" when the pod doesn't answer. Hover the line for the full text. If the instance sets `spec.authentication.passwordFromSecret`, the app reads the password from that Secret and keeps it in memory only. It never writes it to disk or to the log.

The top right of the home page shows "Total Dragonfly vCPU Usage: N Configured · M Active · D Down": N is the vCPU configured over all nodes and watched pods, M the vCPU of the instances answering now, and D the configured vCPU of the instances not answering, so N = M + D. When instances are down, an amber "(K instances down)" follows. A down instance whose thread count was never learned adds nothing to N or D, so the note adds "vCPU unknown", and the drawer shows it as "– configured". Click it to open a drawer with two categories. "K8s Fleet" lists each Dragonfly instance as context / namespace/name with its active and configured vCPU and its pods; it is hidden when no pods are watched. "Other Fleet" lists each node as host:port with its runtime, its active vCPU (or "down") and its configured threads. A pod with a CPU limit counts that limit rounded up to a whole V-CPU, so `1.5` counts 2. A pod without a limit counts the thread count it last reported.

The page needs:
- `kubectl` on the `PATH` of the machine running this app
- a context in your kubeconfig that can read `dragonflies`, `pods`, `secrets` and `services` (for the address outside the cluster), and list `nodes`, `poddisruptionbudgets` and `deployments` (all namespaces) and `nodehealthchecks.remediation.medik8s.io` for the HA checks, can list the medik8s remediation templates and create, patch and delete `nodehealthchecks` to use "＋ NodeHealthCheck" and its "Edit" and "Delete" buttons, can create `dragonflies` and `secrets` to use "＋ Create instance", can patch `dragonflies` to use "Edit", can list `subscriptions.operators.coreos.com` and `daemonsets` (all namespaces) and read `packagemanifests` to show the operators' state, can create or patch `namespaces`, `operatorgroups` and `subscriptions` to use "Install…", and can delete `dragonflies`, `secrets` and `persistentvolumeclaims` to use "Delete"
- the dragonfly-operator installed in that cluster

"＋ Create instance" creates a new `Dragonfly` resource for the operator to run. Its fields:
- **Context** and **Namespace** (blank means `default`).
- **Name**: lowercase letters, digits and `-`, at most 40 characters.
- **Instances**: the total number of pods, one master plus replicas (default 2).
- **Version**: a Dragonfly release such as `v1.2.3`. Blank uses the operator's default image.
- **CPUs** and **Memory (GB)**: the request and limit for each pod. Blank means no limit. Dragonfly runs one thread per CPU and each thread needs 256MB of its maxmemory, which is 80% of the memory limit. So Memory requires CPUs, and 1 GB allows at most 3 CPUs.
- **SSD (GB)**: a tiered storage volume for each pod, set as `spec.tiering`. Dragonfly offloads large string values to it when memory fills. It needs Memory and can be at most 8 times Memory, the same rule as SSD on a container or ssh node. The operator mounts the volume at `/dragonfly/tiering` and adds `--tiered_prefix`. The app also sets `spec.args` to `--tiered_max_file_size=<n>G`. Without that flag, Dragonfly sizes its tiering file from the free space of the node's whole disk rather than the volume (95 GiB on a 4 GB volume in testing), so it could fill the node's disk. The volume size cannot be changed after creation.
- **Password**: stored as the Secret `<name>-password` and referenced from `spec.authentication.passwordFromSecret`.
- **Snapshot schedule** (cron) and **Snapshot volume (GB)**: a volume gives each pod a PersistentVolumeClaim for snapshots, so they survive pod restarts. A schedule needs a volume, because the operator refuses a schedule with nowhere to write.
- **Advanced**: "Pod start" (`OrderedReady` or `Parallel`, which cannot be changed after creation), "Service type", and "Image pull policy". `IfNotPresent` uses images already on the nodes.
- **Evict after (s)** (under Advanced): how long pods stay on a node that stopped reporting before Kubernetes evicts them, from 10 to 3600 seconds. A dead master fails over only after its eviction. Blank keeps the Kubernetes default of 300. The app sets `spec.tolerations` for `node.kubernetes.io/not-ready` and `node.kubernetes.io/unreachable` and keeps any other tolerations. A low value fails over faster, but a short network blip longer than it also moves pods.
- **HA preset** (checked by default): applies every HA fix above to the new instance, so it has at least 3 Instances, preferred anti-affinity on nodes, a zone spread, the replication readiness gate, `IfNotPresent` pulls whatever "Image pull policy" says, and eviction after 30 seconds unless "Evict after" is set. The preview YAML shows the result. Anti-affinity and zone spread are preferences, so a cluster with fewer nodes or zones than pods still runs every pod. "Pods on distinct nodes" then warns.

"Preview" shows the YAML with the password as `***`, and validates it against the cluster with a server-side dry run, so the cluster's own errors appear before anything is created. "Create" is enabled only after a preview of the current values succeeds. It uses `kubectl create`, never `apply`, so an existing name fails instead of being overwritten. After a create, the app watches the instance's namespace if no watched scope already covers it.

An instance's drawer has an "Edit" section under its pods. Opening it fills the fields with the instance's current values: Instances, Version, CPUs, Memory (GB), Snapshot schedule, Evict after (s) and Service type, with the same rules as "＋ Create instance". Clear an optional field to remove it, for example a blank Snapshot schedule removes the schedule and keeps the snapshot volume. "Pod start" and "SSD" are shown but cannot be changed after creation. The operator ignores a change to the SSD volume of an existing instance, because a StatefulSet's volume claims cannot change, so "Edit" never sends one. To resize it, delete and recreate the instance. An instance running an image from another repository shows it under Version; leave Version blank to keep that image, or enter a version to replace it with the Dragonfly release. A Snapshot schedule can be added only to an instance created with a snapshot volume.

"Preview" lists each change as `field: old → new` and validates the patch with a server-side dry run. "Apply" is enabled only after a preview of the current values succeeds and finds something to change. It sends a JSON merge patch with only the changed fields. "Apply" checks that the instance's `spec` is still the one "Edit" loaded, so if anyone changed it in the meantime, the apply fails instead of overwriting their change. Reopen "Edit" to load the new values. Status updates, such as the operator's during a rollout, do not count as changes, so you can edit an instance while it rolls.

Changing Instances adds or removes replicas without restarting the other pods. Changing Service type replaces only the client Service, so pods keep running. Changing Version, CPUs, Memory, Snapshot schedule or Evict after changes the pod template, so the operator restarts the pods one at a time: replicas first, then the master fails over to an updated replica. The preview warns when a change restarts pods. Removing replicas keeps their snapshot and SSD volumes.

The drawer's "Failover drill" section tests failover on an instance with at least 2 ready pods. Type the instance's name and click "Run drill". The app finds the master by its `role=master` label and confirms it with Dragonfly's own `INFO replication`, so the log names it as, for example, `master ha-0 (role:master, 2 replicas)`. Pod numbers don't mark the master: after any failover, the promoted pod stays master. The app writes `drill:<run>:<n>` keys to the master through a port-forward for 10 seconds, checks again that the pod is still master, deletes it, and waits for the operator to promote another pod. Its first acknowledged write to the new master gives the downtime. It then counts the acknowledged keys missing from the new master and deletes its keys. The log ends with a line such as `master ha-0 → ha-1, first write after 1.3 s, 0 of 167 acknowledged keys lost`. Only one drill runs on an instance at a time. If the labelled pod is not master by Dragonfly's account, at the start or before the delete, the drill stops without deleting anything. If no master is elected within 120 seconds, for example because the operator is down, the drill fails and keeps looking for a master for 10 minutes so it can delete its keys.

The drill deletes a real master pod, so run it on a test instance or at a quiet time. Clients see the same outage, and an unplanned failover can lose the last writes before the handover. The results describe the app's own writes at about 17 per second, not your production traffic. A master pod deleted on purpose shuts down gracefully, so the drill measures a planned failover. A failed node takes longer: see "Evict after (s)". If the app stops during a drill, its keys stay on the instance. Delete them with `redis-cli --scan --pattern 'drill:*' | xargs redis-cli del`, adding `-p`, `-h` and `REDISCLI_AUTH` as needed. The operator recreates a deleted master pod either way.

The drawer's "Delete" section deletes the `Dragonfly` resource, and the operator's pods with it. Type the instance's name to enable the button. By default it keeps the password Secret and the snapshot and SSD volumes. Tick "Also delete Secret `<name>-password`" to delete the Secret too; the box appears only when the instance uses the Secret that "＋ Create instance" made. Tick "Also delete snapshot and SSD volumes" to delete the instance's PersistentVolumeClaims (label `app=<name>`), with the snapshots and tiered data on them.

Operator pods never appear in the node list or in `nodes.json`: the operator owns their pods and picks their master, so the node list's Replicate, Promote and Stop actions would fight it. Their metrics appear on the Kubernetes page, and their vCPU counts toward the home page's total.

## License

This project is licensed under the Apache License 2.0. See [`LICENSE`](LICENSE).
