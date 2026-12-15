# kube-migrate

English | [简体中文](README.zh-CN.md)

`kube-migrate` is a command-line tool for migrating workloads and persistent volumes within a Kubernetes or K3s cluster. It orchestrates volume warm-up, online precopy, write quiescence and cutover, data verification, PVC rebinding, and instance recovery in a transaction that can be interrupted and resumed. Use it to move local volumes (`rancher.io/local-path`) between nodes or to migrate storage across StorageClasses.

> Before upgrading, review in-flight migrations, automation scripts, and images against the [upgrade checklist](CHANGELOG.md#upgrade-checklist). Use mover v0.4.0 for new migrations and finish in-flight migrations with the original version.

## Migration paths at a glance

| Migration path | Command | Use case | Transport and dependencies |
| --- | --- | --- | --- |
| **Pod → Pod** | `pod plan` | Move a specific StatefulSet Pod or a single-replica Deployment Pod along with all its PVCs. The tool can infer the source node. | Kubernetes API, read-only PVC scanning, in-cluster mTLS 1.3 (TCP 8730) |
| **Node → Node** | `node plan` | Move workload Pods and their local-path PVCs from a source node to a target node, scoped by namespace. | Kubernetes API, read-only PVC or hostPath scanning, in-cluster mTLS 1.3 (TCP 8730) |
| **SC → SC** | `storage plan` | Move PVCs for a Deployment, DaemonSet, or StatefulSet to a new StorageClass in the same cluster. Supports source StorageClass inference and volume expansion. | **Kubernetes API only, zero SSH**, in-cluster mTLS 1.3 (TCP 8730) |

## Documentation

- For Kubernetes RBAC, registry, node, and local file requirements by migration path, see [Permissions](docs/permissions.md).
- For commands, pass criteria, test resource cleanup, and troubleshooting across all three paths, see [Quick end-to-end verification](docs/e2e.md).
- [Quick start](#quick-start) · [Migration configuration file](#migration-configuration-file) · [Set per-node directories](#set-per-node-directories) · [Supported scope](#supported-scope)
- For every YAML setting, configuration examples, bandwidth and verification tuning, offline distribution, resuming migrations, 11 real-world scenarios, and troubleshooting, see the [Advanced operations and configuration guide](docs/advanced-usage.md).
- For a 3–5 minute introduction to the technology stack, system layers, implementation of the `Pod → Pod`, `Node → Node`, and `SC → SC` paths, and repository layout, see the [Architecture overview](docs/architecture.md).
- For the mTLS 1.3 transport, the rationale for one-shot movers, the proof that the fast metadata guard excludes torn copies, related tools, and three real-world 50 GiB PostgreSQL benchmark runs, see [Design details](docs/design-details.md).
- [Workload migration and recovery limits](docs/workloads.md) · [Cross-StorageClass migration](docs/storage-class.md) · [Precopy convergence criteria](docs/precopy.md) · [Logging and progress reporting](docs/logging.md)

## Quick start

Run the commands below to use the defaults. To customize node directories, precopy, or resource usage, prepare [migration.yaml](#migration-configuration-file) and pass `--config migration.yaml` to `node plan` or `pod plan`.

### 1. Prepare the binary

Download the single-file release for the architecture of the machine running the CLI and verify it.

```bash
sha256sum -c kube-migrate-linux-amd64.sha256
chmod +x kube-migrate-linux-amd64
./kube-migrate-linux-amd64 --version
```

Check that the nodes and credentials are ready.

- The machine running the CLI needs access to the cluster's kubeconfig. The tool automatically checks `KUBECONFIG`, `~/.kube/config`, `/etc/kubernetes/admin.conf`, and `/etc/rancher/k3s/k3s.yaml`.
- All three paths work without SSH, node credentials, or access to the container runtime socket. Make sure the required images can be pulled or are already cached. Distribute them in advance for offline environments.
- `pod` and `node` require `watch pods` and `create pods/eviction` in the workload namespace. Volume scanning uses `get pods/log` to read manifests. The scanner is built into the mover image and runs without `pods/exec` permission.
- `node` scans through PVCs by default. To read local PV directories directly, [set a shared root or override it per node](#set-per-node-directories).
- For `--source` and `--target`, use the **Node names** in the first column of `kubectl get nodes`. If you omit `--source` with `pod plan`, the tool uses the node that hosts the Pod.

### 2. Pod → Pod migration for a single instance

Use the `pod` subcommand to move a single workload instance. Omit `--source` to infer the source node and `--state` to write the checkpoint to `.kube-migrate/state.json`.

```bash
# 1. Plan a single-instance migration. Read-only preflight prints the checkpoint path and next command.
./kube-migrate-linux-amd64 pod plan \
  -n app \
  --pod postgres-0 \
  --target worker-new

# 2. Review the plan and authorize downtime to run the cutover.
./kube-migrate-linux-amd64 pod apply --allow-downtime
```

> To manage several independent migrations at once, specify a custom path with `--state /opt/node-migration/pg/state.json`. The `plan` command creates both the file and its parent directory.

### 3. Node → Node migration by namespace

```bash
# View node names.
kubectl get nodes -o wide

# 1. Plan the migration. Read-only preflight leaves workloads running and excludes kube-system by default.
./kube-migrate-linux-amd64 node plan \
  --source worker-old \
  --target worker-new \
  -n app

# 2. Review the plan and authorize downtime to run the cutover.
./kube-migrate-linux-amd64 node apply --allow-downtime
```

### 4. SC → SC migration within a cluster

To move a workload's PVCs to `longhorn`, omit `--from` if all PVCs being migrated use the same source StorageClass. If they use several, specify `--from` as prompted. Use `--target-size` to change the target volume size. It defaults to the original size.

```bash
./kube-migrate-linux-amd64 storage plan \
  -n app \
  --workload sts/my-service \
  --to longhorn \
  --target-size 50Gi

./kube-migrate-linux-amd64 storage apply --allow-downtime
./kube-migrate-linux-amd64 storage status
./kube-migrate-linux-amd64 storage verify
```

### 5. Check status, resume after a failure, and verify the result

The `pod`, `node`, and `storage` commands all support `status`, `resume`, and `verify`.

```bash
# Check the local checkpoint. pod and node support --json for a redacted report.
./kube-migrate-linux-amd64 pod status

# After fixing the issue, resume from the original state file. Keep the state directory.
./kube-migrate-linux-amd64 pod resume --allow-downtime

# Independently verify the final state and volume bindings.
./kube-migrate-linux-amd64 pod verify
```

> The `plan` command creates the state directory with permissions `0700` and writes a checkpoint. For `pod` and `node`, the default is `.kube-migrate/state.json`, with detailed logs in `.kube-migrate/state.json.log` and a live redacted progress report in `.kube-migrate/state.json.report.json`. For `storage`, the default is `.kube-migrate/storage.json`. Each command accepts only its current checkpoint format, v14 for `node` and `pod` and v4 for `storage`. Finish in-flight migrations with the version that created them.

## Migration configuration file

`node plan` and `pod plan` read YAML through `--config`. `storage plan` reads the same registry, image, and pull credential settings and uses [command-line flags](docs/storage-class.md) for the remaining settings. Command-line flags take precedence. Creating a plan fixes the image references and Secret names. If execution or resumption needs to create a pull Secret automatically, the tool reads the configuration and its specified credentials from the original path.

### Generate and load the configuration

Generate the default configuration for your binary locally, without connecting to the cluster. If you already have a `migration.yaml`, skip generation to preserve the existing file.

```bash
./kube-migrate-linux-amd64 config print defaults > migration.yaml
```

Edit the file as needed, then create a migration plan. This example selects only the `app` namespace.

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new -n app \
  --config migration.yaml
```

### Use a private registry in an offline environment

Set up an HTTPS registry that both the machine running the CLI and the cluster nodes can reach and trust. Use [offline.yaml](examples/offline.yaml) as a reference when editing `migration.yaml`. This example reuses an existing pull Secret for the helper image and lets the tool create a temporary Secret for the mover image.

```yaml
registry:
  repository: registry.example.com/migration
  insecureSkipVerify: false
  auth: {dockerConfig: true}

helper:
  pullSecret: existing-helper-pull
mover:
  pullSecret: ""
```

- For an anonymous registry, omit `auth` and leave both `pullSecret` values empty.
- Use local Docker login credentials when possible. If you use `username` and `password`, set the configuration file permissions to `0600` and keep the file out of version control.
- `registry.insecureSkipVerify` is disabled by default. On a trusted private network, temporarily set it to `true` to skip HTTPS certificate verification when pushing images. Nodes still need to trust the registry certificate when pulling images.
- Each image can reference an existing Secret. If the tool needs to pull an image during execution and no Secret was specified, it runs a Kubernetes SelfSubjectAccessReview (SSAR) for permission to create Secrets in the namespace and to read and delete a Secret with the same name. It then creates one shared `km-pull-<operation ID>` Secret per required namespace and attempts to clean it up at the end of the run.

**Temporary Secrets inherit the registry account's permissions.** Restrict the account to the migration project. If the cluster only allows image pulls, specify an existing read-only Secret for each image. Both images can use the same Secret name.

```bash
./kube-migrate-linux-amd64 images push --config migration.yaml
./kube-migrate-linux-amd64 node plan -n app \
  --source worker-old --target worker-new --config migration.yaml
```

The push command publishes the bundled `busybox:1.36.1` and `kube-migrate-mover:v0.4.0` images for Linux AMD64 and ARM64. Before uploading, it checks both tags, skips tags with matching digests, and stops if a digest conflicts. After uploading, it reads the tags back and verifies their digests. Workload containers and init containers keep their original image references and credentials. See the [offline distribution guide](docs/advanced-usage.md#private-registry-and-pull-credentials).

### Complete default configuration

Copy the configuration below or use [examples/migration.yaml](examples/migration.yaml) from the release bundle. Both have the same effective values as `config print defaults`.

```yaml
# Migration scope. node plan excludes kube-system by default when no namespace is specified.
namespaces: []
excludeNamespaces: [kube-system]

# For a private registry, use a repository such as registry.example.com/migration.
registry:
  repository: ""
  insecureSkipVerify: false
  # Use null for anonymous access, auth: {dockerConfig: true} for Docker login,
  # or the settings below for username and password authentication.
  auth: null
  # auth:
  #   username: kube-migrate
  #   password: "replace-with-registry-password"

# Used only by node plan. Leave empty to scan through PVCs.
nodes:
  hostPath: ""
  # overrides:
  #   worker-01: {hostPath: /mnt/local-path}
  #   worker-02: {hostPath: /data/k3s/storage}

# Online precopy. If both size and entry count are below their thresholds, copy after writes stop.
precopy:
  enabled: true
  rounds: 1
  threshold: 0s          # Run the configured rounds without a time limit on any individual round.
  minBytes: 2Gi
  minFiles: 20000
rsyncBandwidthLimit: 262144  # 256 MiB/s per stream, in KiB/s. Unlimited after writes stop.
rsyncCompress: false
verificationMode: auto      # Options are auto, strict, and fast.

# Capacity to reserve on the target node.
reserve:
  cpu: 200m
  memory: 256Mi
  pods: 2

# Image and resources for temporary helper Pods.
helper:
  image: docker.io/library/busybox:1.36.1
  pullSecret: ""
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}

# Data mover image and resource settings for the source and target.
mover:
  image: docker.io/hardys99/kube-migrate-mover:v0.4.0
  pullSecret: ""
  sourceResources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}
  targetResources:
    requests: {cpu: 100m, memory: 256Mi}
    limits: {cpu: "1", memory: 2Gi}

# Optional workload HTTP health checks. Pod readiness is checked even when this list is empty.
healthChecks: []
```

### Set per-node directories

Set `nodes.hostPath` only if `node plan` needs to mount local PV directories directly. Say the source node `worker-old` uses the K3s storage directory and the target node `worker-new` stores data on a different disk. Replace the existing `nodes` block with the following.

```yaml
nodes:
  hostPath: /var/lib/rancher/k3s/storage
  overrides:
    worker-new:
      hostPath: /mnt/local-path
```

| Node | Effective PV root | Configuration source |
| --- | --- | --- |
| `worker-old` | `/var/lib/rancher/k3s/storage` | Inherits `nodes.hostPath` |
| `worker-new` | `/mnt/local-path` | Uses `nodes.overrides.worker-new.hostPath` |

- Omit `overrides` when both nodes use the same directory. Override keys must exactly match the node names (`metadata.name`) in the first column of `kubectl get nodes`. IP addresses and hostname labels are ignored.
- Use absolute directories managed by an administrator and avoid symbolic links. The path cannot be `/` or contain `..`. Migration stops if a PV directory lies outside its configured root.
- A scan Pod mounts only the specific volume directory, read-only. For example, if the target PV is at `/mnt/local-path/pvc-123`, the Pod can see only that volume's contents. This setting leaves the StorageClass provisioning directory in place. The copy phase reads and writes through PVCs.
- If the namespace disallows `hostPath`, keep `hostPath: ""` and omit `overrides`. `pod plan` always scans through PVCs and ignores node directory settings.

## Defaults and safety boundaries

- **Online precopy** runs 1 round by default at up to `256 MiB/s` per stream. Final sync runs without a bandwidth limit after writes stop. If many files change during the first round, pass `--precopy-rounds 2` to `plan` to reduce the amount of data left to transfer after writes stop. By default, `node` and `pod` skip precopy for volumes smaller than 2 GiB with fewer than 20,000 entries.
- **Two post-quiescence verification modes (`--verification-mode auto`)**
  - For a total requested PVC capacity of `<= 10 GiB`, the tool selects **`strict`**, which verifies SHA-256 digests of the entire contents after writes stop.
  - Above `10 GiB`, the tool selects **`fast`**, which filters the sync using `dev + inode + size + mtime(ns) + ctime(ns)` and compares structural metadata. If any safety prerequisite fails, the tool falls back to whole-volume `--checksum`.
- **Encrypted transport.** The native mover (`v0.4.0`) uses a one-time Ed25519 CA and **mTLS 1.3 (TCP 8730)** for read-only chroot rsync. The image ships without OpenSSH. If the namespace uses NetworkPolicy, allow the target mover Pod to reach the source mover Service on **TCP 8730**.
- **Original volumes are retained.** After migration, old PVs stay in `Released / Retain` and are never deleted automatically. The tool temporarily cordons the source node during cutover and restores its original scheduling state afterward.

## Supported scope

| Area | Supported | Unsupported or blocked at planning |
| --- | --- | --- |
| Workloads | `node` supports StatefulSets (one instance at a time for multiple replicas) and single-replica Deployments with no PVCs or with exclusively used PVCs. `storage` supports Deployments, DaemonSets, and StatefulSets. | Shared PVCs, volumes shared by multiple Deployment replicas, `hostPath` mounts directly attached to workload Pods, static Pods, active Jobs, HPA, and controllers undergoing a rolling update |
| Volumes | `node` supports delayed-binding RWO Filesystem PVCs backed by `rancher.io/local-path`. `storage` supports any CSI StorageClass with dynamic provisioning. | Raw block volumes (Block). Volumes containing hard links, user xattrs or ACLs, FIFOs, sockets, or device files are rejected. |
| Nodes and permissions | Ready nodes in the same cluster with the same architecture. Supports standard Kubernetes and K3s (amd64 / arm64). | Cross-cluster disaster recovery, migration between x86 and ARM, retirement of etcd or control-plane members, and database primary/replica switchover are separate operations. |

For all support requirements, preflight checks, and customization options, see the [Advanced operations and configuration guide](docs/advanced-usage.md).

## Build from source

```bash
# Run code checks and unit tests.
make check
go test -race -count=1 ./...

# Build a development binary for the current architecture. Prepare the matching mover and BusyBox images before running a migration.
go build -o bin/kube-migrate .

# Build the dual-architecture offline images (BusyBox and kube-migrate-mover) and single-file release. Requires Docker Buildx.
make images IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
make release VERSION=0.4.0 IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
```

## License

Copyright 2026 kube-migrate contributors.

Licensed under the [Apache License, Version 2.0](LICENSE). Third-party dependencies and bundled tools retain their respective licenses.

## Acknowledgments

We thank [pv-migrate](https://github.com/utkuozdemir/pv-migrate) author [Utku Özdemir](https://github.com/utkuozdemir) and all the project's contributors. Early versions of kube-migrate used pv-migrate to copy data between Kubernetes PVCs.

We also thank the [rsync](https://rsync.samba.org/) contributors. The built-in `kube-migrate-mover` now uses rsync over mTLS to transfer data.

Thanks to the [Kubernetes](https://kubernetes.io/) community for workload orchestration and the [Rancher local-path-provisioner](https://github.com/rancher/local-path-provisioner) community for local volume provisioning.
