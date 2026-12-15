# Advanced Usage and Configuration

English | [简体中文](advanced-usage.zh-CN.md)

This guide is for operators and developers who need to customize configuration, shorten the write outage for large volumes, deploy offline, or resume an interrupted migration. For quick-start commands, see the [README](../README.md). For the system design and how it works, see the [architecture overview](architecture.md) and [implementation details](design-details.md).

## Configuration Precedence and Default Template

**Explicit command-line flags take precedence over the YAML file, which takes precedence over built-in defaults.** Relative paths in the YAML file are resolved from the directory containing that file. The plan records image references, existing Secret names, and migration parameters. When the tool creates a pull Secret automatically, `apply` and `resume` reload credentials from the original configuration file. For `pod` and `node` migrations, `resume` also accepts `--rsync-bandwidth-limit` and `--rsync-memory-limit` to adjust bandwidth and receiver memory limits for subsequent copies.

Generate a static configuration with the exact defaults for the running version. This command works without connecting to the cluster.

```bash
./kube-migrate-linux-amd64 config print defaults > migration.yaml
```

The following template shows all configurable sections.

```yaml
# 1. Migration scope. Use namespaces as an allowlist. If omitted or empty, use excludeNamespaces.
namespaces: [app, infra]
excludeNamespaces: [kube-system, monitoring, logging]
# pod: postgres-0 # Only for pod plan. Set exactly one namespace in namespaces.

# 2. Online precopy and transfer controls
precopy:
  enabled: true
  rounds: 1
  threshold: 0s
  minBytes: 2Gi
  minFiles: 20000
rsyncBandwidthLimit: 262144 # KiB/s (default 256 MiB/s). Use 0 for unlimited online transfer. Transfers are always unlimited once writes stop.
rsyncCompress: false

# 3. Verification mode and performance options after writes stop
verificationMode: auto # auto | fast | strict

# 4. Node capacity reservation. Increases automatically as needed without creating placeholder Pods.
reserve:
  cpu: 200m
  memory: 256Mi
  pods: 2

# 5. Helper Pod images and resources
# For a private registry, use a repository such as registry.example.com/migration.
registry:
  repository: ""
  insecureSkipVerify: false
  # Use null for anonymous access, auth: {dockerConfig: true} for Docker credentials,
  # or the username and password configuration below.
  auth: null
  # auth:
  #   username: kube-migrate
  #   password: "replace-with-registry-password"

helper:
  image: docker.io/library/busybox:1.36.1
  pullSecret: ""
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}
mover:
  image: docker.io/hardys99/kube-migrate-mover:v0.4.0
  pullSecret: ""
  sourceResources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}
  targetResources:
    requests: {cpu: 100m, memory: 256Mi}
    limits: {cpu: "1", memory: 2Gi}

# 6. Local PV root directory for node migration. Leave blank to use the PVC.
nodes:
  hostPath: ""
  # overrides:
  #   worker-01: {hostPath: /mnt/local-path}
  #   worker-02: {hostPath: /data/k3s/storage}

# 7. Optional application HTTP health checks. Run before migration and after all instances recover.
healthChecks: []
# healthChecks:
#   - name: platform-health
#     url: https://platform.example.com/health
#     expectedStatus: 200
#     insecureSkipVerify: false
```

## Configuration by Section

### 1. Migration Scope (Namespaces and Single Pods)

- **Namespace allowlist.** Set `--namespace` (repeatable or comma-separated) or the YAML key `namespaces` to use the allowlist exclusively.
- **Namespace exclusions.** Without an allowlist, the tool excludes `kube-system` by default. Add exclusions with `--exclude-namespace` or `excludeNamespaces`.
- **Single instance.** Use `pod plan -n <ns> --pod <name> --target <node>` or set `pod: NAME` in YAML. If you omit `--source`, the tool uses the node running the Pod.
- **Automatically skipped workloads.** Namespace inventory skips DaemonSet Pods and static Pods. If you explicitly select one with `--pod`, planning fails.

### 2. Online Precopy, Bandwidth Limits, and Compression

`node plan` and `pod plan` can read the `precopy` configuration through `--config`. Set only the fields you want to change. Unspecified fields use their defaults. For example, `precopy: {rounds: 2}` sets two precopy rounds, and `precopy: {enabled: false}` disables precopy. `storage plan` takes these settings from command-line flags.

| Flag / YAML key | Default | Behavior and tuning |
| --- | --- | --- |
| `--precopy` / `precopy.enabled` | `true` | Sync existing data while the workload runs. Set to `false` to copy everything in a single offline pass after writes stop |
| `--precopy-rounds` / `precopy.rounds` | `1` | Accepts `1–20` rounds. Set it to `2` if a lot of data changes during the first copy |
| `--precopy-threshold` / `precopy.threshold` | `0s` | `0s` lets the workload stop writing after all configured rounds finish. With a positive duration such as `45s`, writes stop only if the measured runtime of the rsync container in one round is at or below the threshold |
| `--precopy-min-bytes` / `precopy.minBytes` | `2Gi` | Skip precopy and copy after writes stop if the source volume's actual usage is below this size **and** its entry count is below `precopy.minFiles`. Set to `0` to force precopy for all volumes |
| `--precopy-min-files` / `precopy.minFiles` | `20000` | Minimum entry count that triggers precopy for volumes with many small files |
| `--rsync-bandwidth-limit` / `rsyncBandwidthLimit` | `262144` | KiB/s (default `256 MiB/s`), **for online precopy only**. Set to `0` for unlimited online transfer. Final sync, retries, and offline copies after writes stop always run without a bandwidth limit |
| `--rsync-compress` / `rsyncCompress` | `false` | Enables rsync compression. Keep it set to `false` on fast private networks. Enable it for compressible data over low-bandwidth links |

**Adjust limits when resuming.** With `pod resume` or `node resume`, use `--rsync-bandwidth-limit` for subsequently created online precopy Pods and `--rsync-memory-limit` for subsequently created receiver movers. Both changes reuse the existing plan.

```bash
# Remove the bandwidth limit for subsequent online precopies and set the receiver memory limit to 4Gi.
./kube-migrate-linux-amd64 pod resume \
  --state /opt/node-migration/task-001/state.json \
  --rsync-bandwidth-limit 0 \
  --rsync-memory-limit 4Gi \
  --allow-downtime
```

### 3. Verification Modes and Large-Volume Tuning

`plan` resolves `--verification-mode` / `verificationMode` and records the result in the checkpoint.

- **`auto` (default).** Chooses `strict` when the total requested capacity of all PVCs in the plan is `<= 10 GiB` and `fast` when it exceeds `10 GiB`.
- **`fast` (recommended for minimizing downtime on large volumes).**
  - Round 1 starts with an empty target and uses `--whole-file`. The tool takes metadata-only snapshots of the source before and after the round (`dev + inode + size + mode + uid + gid + mtime(ns) + ctime(ns)`) and applies a two-second safety window to build the `CleanMetaSet`. Subsequent online rounds automatically skip known stable files with `--manifest-excludes` and continue to add newly stable files to the set. The tool writes a private sidecar file atomically so that `resume` can reuse this information.
  - Once writes stop, the tool scans metadata on both sides concurrently in milliseconds. It skips verified stable files and syncs active or changed files with `--ignore-times --fsync --delete`. If both sides already match, it skips rsync. It then compares the tree structure on both sides with `verify-tree`.
  - If the host clock moves backward, the device changes, the sidecar file is missing, or a retry is needed, the tool **falls back to a full-volume `--checksum`** to preserve verification guarantees.
- **`strict` (full byte-level verification).**
  - After writes stop and the final sync finishes, the tool reads the full contents on both sides in parallel. Rebinding requires matching SHA-256 digests, entry counts, and byte counts.

### 4. Capacity Reservations and Helper Pod Resources

- **`reserve` (node-level reservation).** Preflight compares the target node's Allocatable capacity with the sum of existing target workloads, incoming workloads, and the migration reservation. This calculation requires no placeholder Pods. The tool raises the configured reservation if helper Pods need more resources.
- **`helper.resources` / `mover.sourceResources` / `mover.targetResources`.** Set `requests` and `limits` for the binding and prewarming Pods, source mover Pod, and target mover Pod, respectively. Both values must be positive and satisfy `requests <= limits`.
- **Target mover memory limit.** The default for `mover.targetResources.limits.memory` is `2Gi`, with `requests` set to `256Mi`. In cgroup v1 environments, heavy writes to large volumes can cause dirty pages awaiting flush and kernel slab memory to build up and trigger `OOMKilled`. The default limit helps prevent this.
- **Namespace quota checks.** The tool checks each phase's peak additional use against ResourceQuota and LimitRange independently. This applies to prewarming, binding, online precopy, final sync after writes stop, and workload replacement. It accounts for `reserve` at the node level only.

### 5. Images and Runtime Endpoints

| Setting | Default | Description |
| --- | --- | --- |
| `registry.repository` / `--registry` | Empty | Private registry and project path for migration images |
| `registry.insecureSkipVerify` | `false` | Skip HTTPS certificate verification for the target registry during `images push` only |
| `registry.auth` | `null` | Registry authentication shared by image pushes and automatic pull Secret creation. Omit for anonymous access or use `{dockerConfig: true}` for Docker login credentials |
| `helper.pullSecret` | Empty | Existing Secret referenced by BusyBox helper Pods |
| `mover.pullSecret` | Empty | Existing Secret referenced by copy, scan, and protocol check Pods |
| `mover.image` / `--mover-image` | `docker.io/hardys99/kube-migrate-mover:v0.4.0` | Current mTLS mover on both ends, using protocol version 4 |
| `helper.image` / `--helper-image` | `docker.io/library/busybox:1.36.1` | Used to bind the temporary target PVC |
| `nodes.hostPath` | Empty | Used only for local PV scanning in `node` mode. If set, use a canonical absolute directory path |
| `nodes.overrides.<node-name>.hostPath` | Inherits the shared setting | Matches the Kubernetes Node's `metadata.name` exactly |

Image and resource configuration accept only the fields shown in the table and examples. Run `config print defaults` for the current template.

### 6. Network Policies, Node Directories, and Permissions

- **In-cluster data plane (mutual TLS 1.3).** In the PVC namespace, the native mover creates a source Pod, a target Pod, a one-time ClusterIP Service on **TCP 8730**, and a Secret containing a short-lived Ed25519 CA and certificates for both ends with permissions `0400`. These resources are cleaned up after each round.
  - If the namespace enforces NetworkPolicy, allow the target mover Pod to access the source mover Service on **TCP 8730** and to resolve DNS.
  - Use the label `kube-migrate.io/operation=<operation-id>` to identify the helper resources for this operation.
- **Access permissions.** All three paths work without logging in to nodes. Node and Pod migrations need `watch pods` and `create pods/eviction`. Volume scans use `get pods/log` to read manifests. Read-only scan Pods run without a mounted ServiceAccount token.
- **Mount scope.** Only `node` reads the node root directory configuration. By default, it scans through the PVC. If root directories are configured, the tool verifies that the source and target PVs are under their respective roots, then mounts only the actual PV directories read-only. Use existing directories with canonical paths. Avoid `/`, `..` components, noncanonical separators, symlinks, and parent directories managed by workload users. If the cluster prohibits hostPath, use the default PVC-based scan. Copying uses PVCs on both ends and mTLS.
- **Write-stop safeguards.** The tool pauses if the original Pod is deleted without a termination record, a watch is interrupted, a resource version expires, or the node becomes unreachable. Resuming requires the original checkpoint and replayable events. Avoid force-deleting the Pod.

### 7. Application HTTP Health Checks

`healthChecks` performs an HTTP GET once before migration and once after all instances in the batch recover. The checks verify platform connectivity in addition to Pod readiness. They run without following redirects and accept only URLs without embedded credentials, a query string, or a fragment. Use a stable Service, Ingress, or VIP address because Pod IPs can change during migration.

### 8. Advanced StorageClass Migration Options

The `storage` subcommand can migrate PVCs for a single Deployment, DaemonSet, or StatefulSet to the StorageClass specified by `--to`, without SSH access to the hosts. If the PVCs being migrated all use one source StorageClass, omit `--from` to infer it. If they use multiple source classes, specify `--from` explicitly.

```bash
./kube-migrate-linux-amd64 storage plan \
  -n app \
  --workload sts/postgres \
  --to longhorn \
  --target-size 100Gi \
  --verification-mode auto \
  --precopy-rounds 1 \
  --rsync-bandwidth-limit 262144 \
  --mover-image docker.io/hardys99/kube-migrate-mover:v0.4.0 \
  --state /opt/storage-migration/pg/storage.json

./kube-migrate-linux-amd64 storage apply \
  --state /opt/storage-migration/pg/storage.json \
  --allow-downtime

./kube-migrate-linux-amd64 storage verify \
  --state /opt/storage-migration/pg/storage.json
```

- `--target-size` sets the same capacity for every target PVC. If omitted, each target inherits the source PVC request. The tool measures actual space and inode usage before shrinking and accounts for space used by online precopy only once.
- `--verification-mode` uses the same modes as `node`. Once writes stop, read-only verification runs on both sides in parallel. Strict mode compares full content digests, and fast mode compares tree structure digests.
- **`fast` without SSH.** Short-lived Pods run `kube-migrate-mover meta-scan --base64` and mount the source and target PVCs read-only to collect metadata. The tool falls back to full-volume `--checksum` if remounting a PVC in another Pod changes the filesystem `Device` or if logs exceed the 8 MiB limit.
- **`ReadWriteOncePod` (RWOP) and volumes without consumers.** These volumes skip online precopy and are copied after writes stop.

## Offline Deployment and Multi-Architecture Releases

Build the offline artifacts on a Docker Buildx host with internet access.

```bash
# 1. Build and verify the amd64/arm64 mTLS mover and default helper image archives.
make images IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
# BusyBox is pulled from Docker Hub (docker.io) by default.
# DOCKER_HUB_MIRROR overrides the download location at build time only and preserves the archive tag.

# 2. Verify the embedded bundle and build the release packages for both architectures and the accompanying documentation archive.
make test-bundled IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
make bundle VERSION=0.4.0 IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
```

### Private Registry and Pull Credentials

Use an existing HTTPS registry and project in the deployment environment. Install the registry CA on the runner and on all nodes involved in the migration. Choose the binary that matches the runner's architecture, then run `--version` and check for `bundled=true`. The following examples use the AMD64 release binary.

**Pushing images.** The runner needs push and read permissions on the target project. Set `registry.repository` in [offline.yaml](../examples/offline.yaml), then run the following command.

```bash
./kube-migrate-linux-amd64 images push --config examples/offline.yaml
```

If the registry uses a self-signed certificate and you cannot configure the runner to trust it yet, you can set `registry.insecureSkipVerify: true` on a controlled private network. The push still requires HTTPS. Skipping certificate verification leaves the registry's identity unverified and exposes credentials and images to interception or tampering. The setting applies only to the registry host and port for this push. Token services on other hosts, redirects, the Kubernetes API, image pulls by nodes, and migration mTLS retain their usual verification.

For an anonymous registry, omit `registry.auth` or set it to `null`. If authentication is required, choose one of these methods.

| Authentication method | Configuration | Notes |
| --- | --- | --- |
| Username and password | `registry.auth.username` and `registry.auth.password` | Use a nonempty, single-line password no longer than 64 KiB. Set configuration file permissions to `0600` and keep the file out of version control |
| Docker login credentials | `auth: {dockerConfig: true}` | Reads `~/.docker/config.json`. Use `DOCKER_CONFIG` to specify another directory containing `config.json` |

Docker matches entries in `auths` by registry host and port. If `config.json` references `credsStore` or `credHelpers`, the runner also needs the corresponding credential helper and access to its credential store. A configuration file copied from macOS that relies on Keychain usually cannot authenticate on Linux on its own.

Choose either `dockerConfig: true` or `username` and `password`. If you omit `--config`, `images push` defaults to Docker login credentials. Pass both `--username` and `--password-stdin` to override credentials for this push.

```bash
./kube-migrate-linux-amd64 images push \
  --registry registry.example.com/migration \
  --username kube-migrate --password-stdin < /secure/registry-password
```

Before uploading, the tool checks both tags, skips tags whose digests match, and stops on a digest conflict. It writes each multi-architecture index directly to its target tag, then reads it back and verifies the digest. If the network connection drops, run the command again. If multiple publishers may push the same tag concurrently, enable tag immutability in the registry.

**Pulling images.** The helper and mover images select their credentials independently. The following configuration uses existing read-only Secrets for both images.

```yaml
registry:
  repository: registry.example.com/migration
  insecureSkipVerify: false
  auth: {dockerConfig: true}
helper:
  pullSecret: helper-read
mover:
  pullSecret: mover-read
```

- Each configured Secret must exist in the namespace of the corresponding Pod. Both images can reference the same Secret name. The tool only references these Secrets, leaving you in control of their contents and lifecycle.
- If execution needs to pull a helper image, the corresponding Secret was omitted, and `auth` is configured, the tool creates a `km-pull-<task-id>` Secret in each required namespace. It contains login credentials for the target registry only. Before creating it, the tool uses Kubernetes SelfSubjectAccessReview (SSAR) to check `create secrets` in each namespace and `get secrets` and `delete secrets` for that exact name.
- Temporary Secrets carry the actual permissions of the registry account, including push access if the account has it. For pull-only access from the cluster, specify existing read-only Secrets for both images.
- `plan` parses the YAML and validates the credential bindings without accessing Docker login credentials. The checkpoint stores only the configuration path, image references, and Secret references. `apply` and `resume` load credentials only when a temporary Secret is needed and the permission checks pass. They skip loading credentials for workloads without volumes, stages that only start or verify a workload, and tasks that use existing Secrets for both images.
- The tool attempts to clean up its temporary Secrets both on success and when returning an error. After a forced termination, a resumed task that still needs temporary credentials checks the ownership and contents of any leftover Secret. If only startup or verification remains, resuming checks the task Secret's metadata and leaves the Secret in place for manual review. If the leftover Secret belongs to the current task and its credentials have rotated, confirm ownership, manually delete the Secret, and run `resume`.
- When a private registry is configured and both `auth` and `pullSecret` are omitted, helper Pods rely entirely on the cluster's existing image pull setup. Automatic Secret creation requires `auth`, and pull credentials in the workload template are used by the workload only. The tool preserves workload templates and ServiceAccounts as configured.

**Creating a plan.** All three migration paths can reuse the same configuration file. `storage plan` reads only the registry, image references, and pull Secrets from the file. The other migration parameters come from command-line flags.

```bash
./kube-migrate-linux-amd64 storage plan -n app \
  --workload sts/postgres --to fast-storage --config examples/offline.yaml
```

`registry.repository` replaces the registry and project for the default helper images while preserving the image names and versions. If custom images and the registry setting conflict, choose one configuration. Explicit `--helper-image` and `--mover-image` flags take precedence.

When using a username and password, set `registry.repository` in the YAML file. `--registry` can override the project path on the same host and port. With `dockerConfig: true`, you can supply the registry through `--registry` alone. During planning, and again when execution needs credentials, the tool checks the effective registry against the image references using those credentials. Workload and init container images must be available on the target node.

## State Directory, Resuming, and Diagnosing Differences

### State Directory Layout

The default state directory is `.kube-migrate/` with permissions `0700`. `plan` creates the state directory and checkpoint automatically. `node` and `pod` default to `.kube-migrate/state.json` (v14). `storage` defaults to `.kube-migrate/storage.json` (v4). The tool accepts only the current formats.

| File | Purpose | Notes |
| --- | --- | --- |
| `state.json` / `storage.json` | Private transaction checkpoint with instance identities, volume bindings, migration stages, and verification records | Contains application configuration. Keep it private and **preserve it intact** for resumption |
| `*.log` | Detailed, append-only structured runtime log | First place to look for the cause of a failure |
| `*.report.json` | Atomically updated, redacted live progress report with `ActiveStage` and per-stage `Events` timed in milliseconds | For read-only monitoring. See the progress-report field descriptions in the [migration logging guide](logging.md) |
| `*.lock` | File lock | Prevents multiple processes from operating on the same task concurrently |
| `*.fast-meta.<hash>.gz` | Metadata sidecar for `fast` precopy (permissions `0600`) | Lets `resume` continue using the metadata safeguards. The tool removes it after verification succeeds or a retry is triggered |

Use the following command to extract timings for each stage in the write outage.

```bash
jq -r '.Events[] | select(.status == "succeeded")
  | select(.stage | IN("stop-writes", "manifest-diff", "final-sync", "verify-tree", "parallel-digests", "start-workload"))
  | [.resource, .stage, .startedAt, .finishedAt, .elapsedMillis] | @tsv' \
  /opt/node-migration/task-001/state.json.report.json
```

## Practical Examples

Each example uses a separate directory for `--state`. If an example omits `apply` and `verify`, review the plan, then run `node apply --allow-downtime` and `node verify` with the same `--state`.

### Example 1. Verify Data End to End With the Built-in Demo

```bash
kubectl apply -f examples/demo.yaml
kubectl -n migration-demo wait --for=condition=Ready pod/app-0 --timeout=180s

TOKEN="migration-demo-$(date -u +%Y%m%dT%H%M%SZ)-$$"
printf '%s\n' "$TOKEN" | kubectl -n migration-demo exec -i app-0 -- sh -c 'cat > /data/migration-token'
BEFORE_SHA=$(kubectl -n migration-demo exec app-0 -- sha256sum /data/migration-token)

SRC_NODE=$(kubectl -n migration-demo get pod app-0 -o jsonpath='{.spec.nodeName}')
./kube-migrate-linux-amd64 node plan \
  --source "$SRC_NODE" --target worker-new --namespace migration-demo \
  --state /opt/node-migration/demo/state.json
./kube-migrate-linux-amd64 node apply --state /opt/node-migration/demo/state.json --allow-downtime
./kube-migrate-linux-amd64 node verify --state /opt/node-migration/demo/state.json

AFTER_SHA=$(kubectl -n migration-demo exec app-0 -- sha256sum /data/migration-token)
test "$BEFORE_SHA" = "$AFTER_SHA"
```

### Example 2. Move One Instance With Multiple PVCs in a Replicated StatefulSet

```bash
./kube-migrate-linux-amd64 pod plan \
  -n middleware --pod db-0 --target worker-new \
  --state /opt/node-migration/db/state.json
./kube-migrate-linux-amd64 pod apply --state /opt/node-migration/db/state.json --allow-downtime
./kube-migrate-linux-amd64 pod verify --state /opt/node-migration/db/state.json
```

The tool automatically discovers all PVCs for the instance, such as `data-db-0` and `logs-db-0`, and **rebinds them together only after they all pass verification**. The other replicas stay online.

### Example 3. Move a Stateless Deployment Instance

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace frontend \
  --state /opt/node-migration/frontend/state.json
```

The replacement Pod on the target belongs to the original ReplicaSet and is named `<original ReplicaSet name>-<fixed 5-character suffix>`. The migration reuses the original controller template.

### Example 4. Move Workloads Across Multiple Namespaces

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new \
  --namespace middleware,platform \
  --state /opt/node-migration/multi-ns/state.json
```

### Example 5. Limit Bandwidth for Spinning or Shared Disks

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --config examples/low-impact.yaml \
  --state /opt/node-migration/low-impact/state.json
```

This configuration caps online precopy at `20 MiB/s` (`20480 KiB/s`). The cap applies to online transfers only.

### Example 6. Stop Writes Only When Precopy Meets the Time Threshold

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --config examples/threshold.yaml \
  --state /opt/node-migration/threshold/state.json
```

The tool tries up to two rounds and stops writes only if an rsync round takes `<= 45s`. If neither round meets the threshold, the source service stays online.

### Example 7. Skip Precopy for Small Volumes or When a Full Offline Copy Is Acceptable

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --precopy=false --state /opt/node-migration/no-precopy/state.json
```

### Example 8. Migrate in an Offline Cluster

Follow [Private Registry and Pull Credentials](#private-registry-and-pull-credentials) to push helper images and prepare credentials. Check workload images separately.

### Example 9. Use a Shared Directory Setting With a Per-Node Override

Save the following configuration in `migration.yaml`. The PVs on `worker-old` are under `/var/lib/rancher/k3s/storage`, and those on `worker-new` are under `/mnt/local-path`. These directory settings control where the tool scans. The provisioner continues to use its own configuration.

```yaml
nodes:
  hostPath: /var/lib/rancher/k3s/storage
  overrides:
    worker-new:
      hostPath: /mnt/local-path
```

```bash
./kube-migrate-linux-amd64 node plan --source worker-old --target worker-new -n app --config migration.yaml
```

### Example 10. Enable Additional Platform HTTP Health Checks

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --config examples/health-check.yaml \
  --state /opt/node-migration/with-health/state.json
```

### Example 11. Migrate From an Already Cordoned Source Node

You can plan and run a migration from a source node that is already `SchedulingDisabled`. After migration, the node stays cordoned.

## Troubleshooting

| Symptom or error | What to do |
| --- | --- |
| The state file already exists | Use `status` to inspect the existing task. Use `resume` for that task, or choose a new state directory for a new task |
| The source or target is not a Node name | Run `kubectl get nodes -o wide` and check the node name in the first column and its InternalIP |
| Mover tag mismatch | Check that the mover images on the source and target nodes use the current protocol version. Finish in-progress migrations with the version that created the task |
| NetworkPolicy blocks copying | In the PVC namespace, allow the target mover Pod to reach the source mover Service on **TCP 8730** |
| A PDB blocks eviction | Check whether the other replicas in the group are Ready and check the PDB configuration. Resolve the issue, then resume |
| Capacity or quota preflight fails | Check target node requests, the Pod limit, available disk space and inodes, and the namespace's ResourceQuota and LimitRange |
| Explicit precopy threshold is not met | The source instance stays online. Evaluate the write load or relax the bandwidth limit as appropriate, then run `resume` |
| Copying or verification fails | Preserve the original state file and safeguards. Use the logs to diagnose and fix the cause, then run `resume` |
| YAML changes have no effect on `resume` | `resume` uses the parameters saved in the checkpoint. For an in-progress task, only `resume --rsync-bandwidth-limit` and `--rsync-memory-limit` can change the bandwidth and receiver memory limits for newly created copies |
