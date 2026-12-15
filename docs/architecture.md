# Architecture overview (3–5 minute read)

English | [简体中文](architecture.zh-CN.md)

This guide introduces engineers to the technologies and system layers behind `kube-migrate` and shows how the **`Pod → Pod`**, **`Node → Node`**, and **`SC → SC`** migration paths work. For the rationale behind each design, safety arguments, and benchmark results, see [Design details](design-details.md).

## Purpose and technology stack

`kube-migrate` orchestrates migrations within a Kubernetes or K3s cluster. It ships as a single binary, uses transaction checkpoints, and runs without a resident Operator.

| Layer | Technology | Responsibilities |
| --- | --- | --- |
| CLI and configuration | Go 1.26 + Cobra + `sigs.k8s.io/yaml` | `pod` / `node` / `storage` / `config` / `images` subcommands, automatic source node and StorageClass inference, configuration merging by precedence, interactive terminal output and JSONL logs |
| Kubernetes orchestration | `client-go` + `controller-runtime` | Resource inventory, exclusive Lease locking, PDB-aware eviction, PVC/PV rebinding, and workload recovery |
| Concurrent-write protection during cutover | `ValidatingAdmissionPolicy` (v1) + per-endpoint probes for `default/kubernetes` | Verifies that admission blocks recreation on every API server endpoint before stopping writes, preventing controllers from recreating Pods that would mount partially migrated volumes |
| Cross-node transport | Custom `kube-migrate-mover` (mTLS 1.3 + one-time Ed25519 CA and certificates + read-only chroot rsync 3.5.2, TCP 8730) | Mutually authenticated, encrypted delta transfers with no OpenSSH dependency, exclusion filtering for online and offline syncs, and structured progress reports |
| Volume scanning | Read-only Pods running `kube-migrate-mover` directly | Disk usage inventory, mount boundary checks, metadata manifests, and parallel verification |
| Transaction persistence | Atomically persisted checkpoints (`state.json` / `storage.json`) and metadata sidecar files (`*.fast-meta.*.gz`) with permissions `0600` | Allows idempotent resumption (`resume`) from an interruption at any stage and protects target volumes that have already received workload writes |

## System layers

```mermaid
flowchart TB
    CLI["CLI entry points (cmd/: pod / node / storage / config / images)"]
    subgraph Orchestration["Transaction orchestration"]
        NM["Node engine (internal/nodemigrate)"]
        SM["Storage engine (internal/storagemigrate)"]
        CP["Checkpoint and sidecar persistence (state.json + .fast-meta.gz)"]
    end
    subgraph Core["Shared core logic"]
        FS["Filesystem scanning and metadata guard (internal/filesystem)"]
        NC["Native mTLS copy orchestration (nativeCopier)"]
        PROTO["Mover protocol and capability labels (internal/moverproto)"]
    end
    subgraph Runtime["Runtime and cluster infrastructure"]
        K8S["Kubernetes API (Lease / VAP / Pod / PVC / PV)"]
        MOVER["In-cluster mover Pod (mTLS 8730 + rsync 3.5.2 + meta-scan)"]
        HOST["Read-only scan Pod (PVC or optional hostPath for node only)"]
    end

    CLI --> NM
    CLI --> SM
    SM -.Reuses RunPrecopyRounds and nativeCopier.-> NM
    NM --> CP
    SM --> CP
    NM --> NC
    NM --> FS
    SM --> FS
    NC --> PROTO
    NM --> K8S
    SM --> K8S
    NC --> MOVER
    SM -.Runs a meta-scan Pod without SSH.-> MOVER
    NM --> HOST
    HOST -.Reuses algorithms.-> FS
    MOVER -.Reuses algorithms.-> FS
```

**Core design principles**

- All three paths use the same mover image and compute manifests, digests, and exclusion lists through `internal/filesystem`.
- **Short-lived resources on demand.** Helper Pods, one-time mTLS certificates, Services, and admission policies are all tied to the current operation ID and cleaned up at the end of each round. The target cluster needs no resident controller.

## The three migration paths

### 1. `Pod → Pod` migration for a single instance

Select a workload instance in one namespace, either a StatefulSet Pod at a specific ordinal or a Pod from a single-replica Deployment that has exclusive use of its PVCs. If `--source` is omitted, the tool infers it from the Pod's current node. It moves only the selected instance and all its PVCs to the target node, leaving other workloads on the source node unaffected.

```mermaid
flowchart LR
    P1["Identify the instance (Pod UID, controller, and all PVCs)"] --> P2["Prepare temporary PVCs/PVs and prewarm images on the target node"]
    P2 --> P3["Run online precopy (mTLS on TCP 8730, source Pod online)"]
    P3 --> P4["Enable VAP protection and evict the source Pod (confirm exit via Pod watch)"]
    P4 --> P5["Compare files, run final sync, and verify after writes stop (fast/strict)"]
    P5 --> P6["Rebind PVCs under their original names to the target PVs (old PVs keep Retain)"]
    P6 --> P7["Remove protection and restore the original instance to Ready on the target node"]
```

- **Identity preservation.** StatefulSets keep the original Pod name and ordinal. For a Deployment, the original ReplicaSet adopts the replacement Pod on the target node. Service and controller UIDs stay the same.
- **Atomic checks across volumes.** If an instance mounts multiple PVCs, rebinding starts only after every PVC passes verification. The instance starts only after all PVCs are rebound.

### 2. `Node → Node` migration by node or namespace (`node plan`)

This path uses the same per-instance state machine as `Pod → Pod`. During planning, it inventories all supported instances on the source node that match the namespace allowlist or denylist. It then migrates them **one at a time**.

```mermaid
flowchart TB
    N1["Inventory in-scope instances on the source node and check node capacity and quotas for the batch"] --> N2["Prewarm missing default helper and workload images on the source and target nodes"]
    N2 --> N3["Temporarily cordon the source node (restore its original scheduling state afterward)"]
    N3 --> N4["Run the full Pod → Pod workflow for one instance at a time"]
    N4 --> N5{"Any instances left to migrate?"}
    N5 -- Yes --> N4
    N5 -- No --> N6["Restore the source node's original scheduling state and check the health of the whole batch"]
```

- One exclusive Lease covers the entire batch. The tool persists the transaction checkpoint and refreshes the redacted report as soon as each instance finishes. If an instance fails, the tool preserves the current state so that you can fix the problem and run `resume` from the original checkpoint.

### 3. `SC → SC` migration within a cluster (`storage plan`)

This path moves the selected PVCs of one Deployment, DaemonSet, or StatefulSet to the target StorageClass (`--to`) in the same cluster. If all selected PVCs share a source StorageClass, omit `--from` to infer it. Optionally change the size with `--target-size`. **The entire migration uses only the Kubernetes API and has no SSH dependency.**

```mermaid
flowchart LR
    S1["Dynamically provision all temporary PVCs in the target StorageClass (optional capacity measurement)"] --> S2["Run online precopy (co-locate the source mover for single-node RWO and skip RWOP)"]
    S2 --> S3["Stop the workload (scale Deployments and StatefulSets to 0 or temporarily change DaemonSet scheduling constraints)"]
    S3 --> S4["Watch Pods and confirm no mounts remain"]
    S4 --> S5["Run final sync (fast filters differences via meta-scan Pods, strict uses whole-volume checksum)"]
    S5 --> S6["Rebind PVCs under their original names to the target PVs and recreate StatefulSet claim templates if needed"]
    S6 --> S7["Restore replica counts and scheduling constraints and wait for all Pods to be Ready"]
```

### Migration paths compared

| Dimension | `Pod → Pod` | `Node → Node` | `SC → SC` |
| --- | --- | --- | --- |
| Entry point | `pod plan -n <ns> --pod <pod> --target <node>` | `node plan` | `storage plan -n <ns> --workload <kind/name> --to <sc2>` (specify `--from` when there are multiple source StorageClasses) |
| Node login | None required | None required | None required |
| Data transport | mTLS 1.3 + rsync 3.5.2 (TCP 8730) | mTLS 1.3 + rsync 3.5.2 (TCP 8730) | mTLS 1.3 + rsync 3.5.2 (TCP 8730) |
| Volume scanning | Read-only PVC | Read-only PVC or read-only hostPath scoped to the PV directory | Read-only PVC |
| How writes stop | VAP admission blocking, PDB-aware eviction, and confirmation via Pod watch | VAP admission blocking, PDB-aware eviction, and confirmation via Pod watch | Controller scaled to 0 or DaemonSet scheduling paused, with Pod watch |
| Checkpoint file | `state.json` (v14) | `state.json` (v14) | `storage.json` (v4) |

## Shared migration state machine during cutover

All three paths use the same forward-only state transitions to cut over each volume safely.

1. **Prepared (ready to migrate).** The temporary target PVC and PV are bound, and capacity and topology preflight checks have passed.
2. **Precopying → PrecopyReady (online precopy).** The source workload stays online. In `fast` mode, the tool takes source metadata snapshots before and after Round 1 and subsequent rounds, progressively promotes stable files into `CleanMetaSet`, and persists the set in a sidecar file.
3. **Stopped (writes have stopped).** The source workload Pods and their underlying containers have exited, and no other consumers have the volumes mounted.
4. **Copying → Copied (final sync).**
   - In `fast` mode, the tool scans metadata on both sides concurrently after writes stop, excludes files verified to be stable, and syncs only dirty files (`--ignore-times --fsync --delete`). It falls back to whole-volume `--checksum` if any safety prerequisite fails.
   - In `strict` mode, the tool runs `--checksum --fsync --delete` across the whole volume, then computes full content digests on both sides in parallel.
5. **Verified (cleared to cut over).** In `fast` mode, both filesystem trees must match structurally. In `strict` mode, the full SHA-256 digests must match. The tool removes the metadata sidecar file.
6. **Switching → Started (rebind and recover).** The old PV keeps `Retain`. The original-name PVC binds to the new PV, and the tool restores the workload and waits for Ready.

## Repository layout

| Directory or file | Responsibility |
| --- | --- |
| `main.go`, `cmd/` | Register the five public command groups `node`, `pod`, `storage`, `config`, and `images` |
| `cmd/config/` | Registers `config print defaults` and writes YAML |
| `internal/cli/` | Merges explicit command-line arguments with the configuration file and handles shared help and output |
| `internal/cli/workload/` | Orchestrates command flows shared by `node` and `pod`, progress reporting, and resume parameters |
| `internal/config/` | Defines the configuration schema and defaults, parses configuration strictly, and validates and loads registry credentials |
| `internal/kubeclient/` | Selects the kubeconfig and sets up cluster connections, Pod watches, log streams, and admission probe clients |
| `internal/toolassets/` | Reads embedded images, verifies versions and digests, and publishes dual-architecture images |
| `internal/nodemigrate/` | Main `node` migration engine, instance protection, image prewarming, `native_copier.go`, precopy, and `fast_meta_final_sync.go` |
| `internal/storagemigrate/` | Cross-StorageClass `storage` engine, online precopy, `fast_meta.go` (SSH-free scan Pods), capacity probes, and rebinding |
| `internal/filesystem/` | Read-only volume scanning (`scan.go`), SHA-256 manifests (`manifest.go`), and core metadata guard logic (`meta_manifest.go`) |
| `internal/moverproto/` | Mover JSON event protocol, default port (8730), and image capability label constants |
| `internal/nodemigrate/pod_inspector.go`, `pod_exit.go` | Read-only volume scanning, API authorization preflight, and exit event confirmation |
| `internal/nodemigrate/registry_secret.go` | Preflights permissions by namespace and Secret name, loads registry credentials on demand, and manages operation-scoped temporary Secrets |
| `internal/progress/` | Renders live terminal progress bars, plain text, and redacted JSON reports |
| `tools/kube-migrate-mover/` | In-cluster mTLS mover image source (`serve` / `sync` / `protocol` / `inventory` / `check-mounts` / `meta-scan` / `verify`) and Dockerfile |
| `tools/embed-tools/`, `tools/check-bundle/` | Package and validate dual-architecture offline assets and run release checks |
