# field-engineering

Field engineering projects for Dragonfly. Each project lives in its own top-level folder.

## Projects

| Folder | What it is | Upstream |
|---|---|---|
| [`r2dfly-nifi`](./r2dfly-nifi) | Migrates data from Redis or Valkey to Dragonfly on Apache NiFi | [owentechnologist/r2dfly-nifi](https://github.com/owentechnologist/r2dfly-nifi) |
| [`dragonfly-py-sql`](./dragonfly-py-sql) | Python SQL driver that runs queries through Dragonfly search indexes on JSON or HASH data | [owentechnologist/dragonfly-py-sql](https://github.com/owentechnologist/dragonfly-py-sql) |
| [`agent-load-check`](./agent-load-check) | Counts every command an AI agent sends to Redis, Valkey, or Dragonfly, and reports its load | None. This folder is the source. |
| [`dragonfly-fleet-manager`](./dragonfly-fleet-manager) | Web UI that starts, installs, replicates and monitors Dragonfly instances, locally, in podman, or on VMs over ssh | None. This folder is the source. |

## Update a project from its upstream

Each folder with an upstream is a snapshot of that repository, added with `git subtree --squash`. Every
update arrives as one squashed commit, so this repository does not carry the upstream history.

To bring a folder up to date with its upstream `main`:

```bash
git subtree pull --prefix=r2dfly-nifi https://github.com/owentechnologist/r2dfly-nifi.git main --squash
git push
```

Make changes in the upstream repository, not here. A change made only in this folder conflicts
with the next update.

## Add a project

```bash
git subtree add --prefix=<folder> <repository-url> <branch> --squash
git push
```

Then add a row to the table above.
