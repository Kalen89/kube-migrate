# Design details, trade-offs, and benchmarks

English | [简体中文](design-details.zh-CN.md)

This document describes how the core mechanisms in `kube-migrate` work and why they were chosen. It captures the alternatives considered in several architecture reviews and presents three real-world benchmark runs with a 50 GiB+ PostgreSQL 18.7 workload.

## 1. Why the data transport moved from OpenSSH to mTLS 1.3

Early releases and `pv-migrate` started temporary `sshd` and rsync-over-SSH containers in the cluster. This made images larger, added the OpenSSH attack surface, and could trigger directory ownership and permission errors inside containers, such as the strict checks on `/run/km-work`. It also made structured progress reporting and capability negotiation difficult.

The current implementation is in [native_copier.go](../internal/nodemigrate/native_copier.go) and [tools/kube-migrate-mover/main.go](../tools/kube-migrate-mover/main.go).

1. **A separate short-lived trust chain for each copy.** For each copy attempt, the orchestrator generates a self-signed Ed25519 CA, a server certificate bound to the DNS name of an ephemeral ClusterIP Service, and a client certificate, all in memory. It mounts only the credentials each role needs from read-only Secrets with permissions `0400`, then destroys them when the copy finishes.
2. **Mandatory mutual TLS 1.3 authentication and read-only chroot rsync.** The source mover Pod mounts the source PVC read-only and listens on **TCP 8730**. Only after validating the client certificate does it start `rsync --daemon` over a pipe. It enforces `read only = yes`, `use chroot = yes`, and `munge symlinks = no`, and rejects options such as `copy-links` that could escape the volume boundary.
3. **Transparent local proxy on the target.** On the target, `kube-migrate-mover sync` listens on a random loopback port at `127.0.0.1` and forwards the rsync TCP stream to the source over mTLS on port 8730. It also parses `--info=progress2` output into structured JSON progress and writes it to `/dev/termination-log`. If the process is interrupted, the exact sync duration can still be recovered from the Pod's termination log.
4. **Image protocol checks.** Packaging checks the mover's `transport=mtls` and `protocol=3` labels. During migration, temporary scan Pods run the actual mover's metadata scan against empty directories on both sides and verify the output prefix.

## 2. Why one-shot, on-demand movers are the default

In the first 50 GiB PostgreSQL benchmark, writes were stopped for **2 hours 1 minute 6 seconds**, including **1 hour 48 minutes 30 seconds** spent in `rsync --checksum` alone. We evaluated two options.

- **Option A** runs a persistent `inotify`/`fanotify` watcher on the source and uses a SQLite queue to push changes continuously.
- **Option B** keeps a one-shot mover for each round and eliminates the full-volume read after writes stop on the fast path.

We chose **Option B** as the standard approach for four reasons.

1. **Two kinds of whole-volume checks differ in cost by a factor of 2,000.**
   - **Metadata-only scan** (`stat` for paths, sizes, and timestamps) takes just **0.3–2.7 seconds** for 10,000 entries across 53 GiB.
   - **Byte-by-byte file reads** (`rsync --checksum` or full SHA-256) take **108 minutes** in a single stream on a slow disk reading at 4–5 MiB/s.

   The bottleneck was the default single-threaded whole-volume `--checksum` after writes stopped. The one-shot mover's directory walk was fast.
2. **Persistent watching still requires full-volume reads in `strict` mode.**
   - Linux `inotify`/`fanotify` events alone **cannot establish byte-for-byte equality**. Event queues can overflow, node restarts can discard state, `mmap` writes have notification gaps, and event coverage varies across CSI drivers.
   - Zero-trust, byte-level verification (`strict`) requires a full content read after writes stop to compute the final digest, whether online sync used continuous pushes or a one-shot precopy. Replacing a single-stream `--checksum` followed by a second scan with concurrent reads and digest reuse offers a much larger gain than adding a daemon.
3. **One-shot movers simplify orchestration and recovery.**
   - With no long-lived in-memory state, a failed copy can be retried deterministically. The checkpoint needs only the stage and object UIDs.
   - Starting, stopping, and cleaning up one mover Pod took just ~9–11 seconds in tests. This overhead is negligible for 90% of typical volumes, which have tens of thousands to a little over a hundred thousand files.
   - The `node` and `storage` paths share the same stateless copy orchestration.
4. **Persistent watching may be useful as an optional accelerator.**
   - An optional, short-lived watcher queue on the `node` path is worth considering for **millions of small files**, where even one `stat` walk takes several minutes, or **write-heavy volumes that wait a long time for a maintenance window after precopy**. The queue must be safe to discard at any time, and the consistency proof must remain independent of it.
   - A future trial would have to account for watcher trade-offs. `inotify` inside the mover Pod requires no `CAP_SYS_ADMIN`, but is subject to the `max_user_watches` limit on watched directories and races when directories are created. Host-level `fanotify` (`FAN_MARK_MOUNT` / `FAN_MARK_FILESYSTEM`) needs O(1) watches and requires `CAP_SYS_ADMIN`. On a shared `local-path` filesystem, it also sees events from other workloads on the same disk.

## 3. How the `fast` metadata guard prevents torn copies

### 1. Why running rsync without `--checksum` is risky

Linux filesystem timestamps have several properties that matter here.

- Mount options such as `noatime` and `relatime` can suppress `atime` updates. Standard Linux filesystems (ext4 / XFS / Btrfs) provide no mount option to disable `mtime` or `ctime`. With `lazytime`, persistence is deferred and local `stat()` calls still see current values.
- **By default, rsync compares only `size` and second-resolution `mtime`.** This leaves two gaps.
  1. **Same-size overwrite within the same second.** A file can finish copying and then be overwritten in place with the same number of bytes within that second. Its second-resolution `mtime` and `size` stay the same. The PostgreSQL file-level backup documentation warns about this case.
  2. **Timestamps reset from user space.** An application or tool can call `utimensat` to restore an older `mtime`.
- **Checking the device, inode, and nanosecond `mtime` and `ctime` closes these gaps for most writes.** Even root cannot use a standard system call to forge `ctime` or set it back. Replacing a file changes its inode and `ctime`, and nanosecond resolution catches almost all writes within the same second.

### 2. Why an online precopy cannot exclude a torn copy

Consider a guard that only checks for source changes during the last round before writes stop. Suppose the database is rewriting file `A` during Round 1. That round can leave a **torn copy containing both old and new bytes** with the same size and second-resolution `mtime` as the final file. Round 2 uses rsync's default comparison and skips it as unchanged. If the source leaves `A` untouched until writes stop, a check based on Round 2 alone would incorrectly treat that torn copy as synchronized.

The diagram gives the **inductive argument for preventing torn copies** in [meta_manifest.go](../internal/filesystem/meta_manifest.go) and [fast_meta_final_sync.go](../internal/nodemigrate/fast_meta_final_sync.go).

```mermaid
sequenceDiagram
    participant S as Source volume (live → writes stopped)
    participant E as kube-migrate engine
    participant T as Temporary target volume (empty → prewarmed → synchronized)

    Note over S,T: Round 1 (empty target, full copy with --whole-file)
    E->>S: 1. Capture srcBefore_1 (Lstat only, record host time t0)
    S-->>T: 2. Copy all files with mTLS rsync --whole-file
    E->>S: 3. Capture srcAfter_1 (Lstat only, record host time t1)
    Note over E: Promotion criteria (BuildCleanMetaSet):<br/>Same Device, monotonic clock, and before==after (including ino/mtime_ns/ctime_ns)<br/>mtime and ctime must precede t0 - 2s. Add to CleanMetaSet and persist as a 0600 gzip sidecar.

    Note over S,T: Round 2+ (enabled as needed for write-heavy workloads)
    E->>S: 4. Capture srcBefore_k and exclude unchanged files in CleanMetaSet
    S-->>T: 5. mTLS rsync --allow-vanished --manifest-excludes (force --ignore-times for non-clean files)
    E->>S: 6. Capture srcAfter_k, promote newly stable files with MergeCleanMetaSet, and update the sidecar

    Note over S,T: Cutover (workload stopped and no mounts remain)
    par Scan post-quiescence metadata concurrently (~380ms)
        E->>S: 7a. final-meta-manifest (strict, reject ENOENT)
        E->>T: 7b. final-meta-manifest
    end
    Note over E: Exclusion criteria (PlanFastFinalSync):<br/>File is in CleanMetaSet and srcStopped == clean (all fields match at nanosecond precision)<br/>dstStopped matches (type/mode/uid/gid/size/mtimeSec) and the path has no glob metacharacters
    S-->>T: 8. Final rsync --manifest-excludes --ignore-times --fsync --delete (transfer dirty files only)
    E->>S: 9. Run verify-tree concurrently (~160ms), remove the sidecar, and rebind the PVC
```

**Implementation details**

1. **Source host clock and a 2-second safety window.** The tool captures `StartedAtUnixNano` and `FinishedAtUnixNano` on the source host itself, eliminating skew between the machine running the CLI and the node. It requires both file timestamps, `mtime` and `ctime`, to be strictly earlier than `t0 - 2s` and checks that the clock moves monotonically across rounds. A backward clock jump immediately invalidates the evidence and triggers a fallback to `--checksum`.
2. **Promote only from rounds that force a copy.** Round 1 starts with an empty target and uses `--whole-file`. Round 2 and later use `--ignore-times` for files outside the `clean` set and exclude already-clean files. Any file modified during the copy or within the 2-second window stays out of the `clean` set, so an undetected torn copy cannot be retained on the target.
3. **Include stable 0-byte files in the `clean` set.** Empty regular files go through the full metadata check too. The exclusion list orders files by descending size, prioritizing larger files when the 20,000-entry or 512 KiB budget is exceeded. This avoids needlessly rewriting large numbers of empty files with `--ignore-times --fsync` after writes stop.
4. **Tolerate `ENOENT` online and fail on it after writes stop.** An online `meta-manifest` scan of a running database can safely skip a temporary file that disappears between `WalkDir` and `Lstat` (`ENOENT`). If a directory disappears, `fs.SkipDir` prevents orphaned entries. After writes stop, `final-meta-manifest` rejects every `ENOENT` and checks host mount boundaries before and after the scan.
5. **Compare second-resolution `mtimeSec` on the target.** The rsync transport preserves `mtime` at second resolution by default. Across source rounds, the guard uses `mtime(ns) + ctime(ns) + inode` for nanosecond-precision comparison. After writes stop, the target comparison uses `type + mode + uid + gid + size + mtimeSec`. When `AlreadyAligned` skips rsync for the whole volume, it also checks `mtimeSec` for directories and symlinks so changes to empty-directory timestamps are detected.
6. **Sidecar persistence supports `resume`.** The tool compresses `CleanMetaSet` and writes it atomically to a private sidecar file with permissions `0600` beside the state file. It binds the file to `OperationID + Namespace + PVCName + PVCUID + SourcePVUID + TargetPVUID`. The `state.json` checkpoint version stays the same. The sidecar is removed idempotently after successful verification or when a retry is triggered.
7. **Trust boundaries and the role of `strict` mode.** On Linux ext4, `mtime` and `ctime` can theoretically miss repeated `mmap(MAP_SHARED)` writes to the same already-dirty page, silent disk bit flips (bit rot), or deliberate host clock tampering. For workloads that require zero-trust byte-level verification, use `--verification-mode strict`, optionally with `--manifest-final-sync` and `--parallel-digest`.

## 4. How `storage` (SC → SC) reuses the guard without SSH

1. All three migration paths run read-only scans through [scan_pod.go](../internal/nodemigrate/scan_pod.go). Pod and Node migrations check the protocol reported by the running image during `inventory`. Before precopy or write quiescence, Storage runs a `protocol` Pod without volume mounts to check the planned consumer nodes and the target volume's binding node.
2. **Short-lived, read-only `meta-scan` Pods.** The same `kube-migrate-mover` image runs `kube-migrate-mover meta-scan --path=/volume --mode=... --base64`. An unprivileged Pod mounts the source PVC or temporary target PVC with `ReadOnly: true` and emits a single line of the form `KM_META_MANIFEST_B64:<base64>`.
3. **Three storage-specific safeguards**
   - **Truncation from kubelet log rotation.** By default, kubelet rotates container logs at 10 MiB. `meta-scan --base64` caps its single-line Base64 output at **8 MiB**, enough for about 100,000 files. If the cap is exceeded, it exits cleanly with code 3 and triggers a fallback to `--checksum`.
   - **Pod leaks after creation timeouts.** Pods use the deterministic name `meta-<copyID>-<side>`. Even if `Client.Create` times out or is canceled, deferred cleanup uses `context.WithoutCancel` to look up the Pod by name, confirm its operation label, and delete it by UID. This prevents a leftover Pod from holding the PVC.
   - **Device ID changes on remount and false capacity failures with `--target-size`.** If `st.Dev` changes when NFS or dynamic CSI volumes are remounted, the `CleanMetaSet` check falls back to `--checksum` automatically. The target probe in `space.go` accounts for blocks and inodes already allocated by precopy, avoiding false out-of-space errors with `--target-size`.
4. After the post-quiescence sync, a read-only `verify` Pod runs on each side and returns a content or structural digest in its container termination message. Both results must agree on SHA-256, entry count, and total bytes. If a result is missing or the results differ, the tool preserves the original PVC and blocks cutover.

## 5. Other design trade-offs

| Question | Decision | Rationale |
| --- | --- | --- |
| Replace per-file `--fsync` with `syncfs`? | **Keep the current default.** | `syncfs(dirfd)` flushes the **entire mounted filesystem**. Since `local-path` is normally a subdirectory on a shared host disk, `syncfs` would pull dirty pages from unrelated workloads into the outage window. Excluding 0-byte files has brought the number of dirty files after writes stop down to a few dozen, making `--fsync` the more predictable and safer choice. |
| Enable rsync `--inplace` for large files? | **Defer.** | An interruption can leave a partially updated destination file. That breaks the scratch-space budget based on atomic replacement via temporary files in [space.go](../internal/filesystem/space.go). It also affects sparse file and hard link semantics. |
| Can strict verification reuse pre-copy digests? | Verify independently. | Read source and target concurrently after final sync to verify the bytes actually written to disk. |
| Keep `Retain` on new PVs? | **Keep it and document it explicitly.** | Both `prepareVolume` and `validateInstance` in the `node` path require the target PV to use `Retain` to prevent accidental data deletion during cutover. Restoring the original StorageClass reclaim policy would require a separate decision about when to restore it and how to preserve compatibility with `verify`. |

## 6. Comparison with related tools

| Tool | Purpose and mechanism | Relationship to `kube-migrate` |
| --- | --- | --- |
| **VolSync (`rsync-tls`)** | Kubernetes Operator for asynchronous disaster recovery using mTLS rsync and CSI snapshots | `kube-migrate` uses the same mTLS rsync approach as a CLI for one-off migrations without a resident Operator. VolSync's `VolumeSnapshot → staging PVC` model could enable online warm-up for `RWOP` volumes on the `storage` path. |
| **pv-migrate** | CLI for one-off offline PVC copies (SSH + rsync or rclone) | Early versions delegated copying to pv-migrate. `kube-migrate-mover` now transfers the data over mTLS. |
| **fpsync / rclone** | Concurrent directory syncs across multiple streams | These tools inspired concurrent disk reads (`scan.go`, 2–8 workers). Final sync still uses a single tree to avoid directory and deletion races from concurrent `--delete` operations. |
| **Syncthing v2 / Kopia / casync** | Persistent block-level indexing and content chunk deduplication | Locating changed blocks in large, frequently written files still requires disk reads. If very large hot files come to dominate downtime, dynamic `-B` block sizes could be tested for those files. |
| **lsyncd / csync2 / fanotify** | Kernel event watching with a persistent set of dirty files | Useful for tracking online changes across large numbers of small files. Integrity verification after writes stop still applies, so watching remains a possible accelerator and stays off the critical path. |

## 7. Three 50 GiB+ PostgreSQL 18.7 benchmark runs on a three-node K3s test cluster

We ran three comparisons on `app/postgres-0` in a three-node K3s test cluster (`node-a` / `node-b` / `node-c`, Ubuntu 24.04, K3s v1.34.13). Single-stream direct I/O reads ran at about 4–5 MiB/s. The workload contained a 50 GiB test table, and its full volume held about 53–58 GB and 10,000 entries.

| Metric | Run 1 (`node-a → node-b`, original `--checksum` + `strict`) | Run 2 (`node-b → node-c`, v1 `fast` guard, operation `54958a5fa158a5a9`) | Run 3 (`node-c → node-b`, v2 `fast` + 0-byte file exclusions + Round 2 promotion + **sustained write load**, operation `9a7e8dd61693bc73`) |
| --- | ---: | ---: | ---: |
| Full volume size | 53.15 GiB / 10,697 entries | 54.08 GiB (58.07 GB) / 9,992 entries | 54.08 GiB (58.07 GB) / 10,003 entries |
| Online precopy | ~2h 25m over 4 rounds (capped at 50 MiB/s at one point) | 23m 06s over 2 rounds (Round 1 was 22m 44s, Round 2 was 1.21s) | 35m 31s over 2 rounds (Round 1 was 35m 05s, Round 2 was **3.74s**) |
| Compare manifests after writes stop (`manifest-diff`) | None | **373 ms** | **387 ms** |
| Excluded files / dirty files | Whole-volume scan | 7,100 files excluded (58.04 GB), **2,860** dirty files left (including 0-byte files) | **9,951** files excluded (58.04 GB, **99.95%**), only **20** dirty files left (27.50 MB) |
| Final sync after writes stop (`final-sync`) | **1 hour 48 minutes 30 seconds** (6,510 seconds) | **12.05 seconds** | **12.02 seconds** (**541× faster**) |
| Verification after writes stop | **11 minutes 43 seconds** (SHA-256 on both sides) | **161 ms** (`verify-tree`) | **163 ms** (`verify-tree`) |
| PVC rebinding + PostgreSQL startup to Ready | ~50 seconds | ~49.7 seconds | ~49.4 seconds (16.6 seconds to rebind + 32.5 seconds to start) |
| **Total downtime (`Stopped → Ready`)** | **2 hours 1 minute 6 seconds (7,266 seconds)** | **62.53 seconds** | **61.97 seconds (117× shorter)** |

### Sustained-write verification in Run 3

- **Sustained writes during precopy.** During the 35.6-minute online precopy, a background script committed one row to `km_live_write_20261213` every 3 seconds until 2 seconds before writes stopped. It committed **672 rows** in total, with `kubectl exec + psql` averaging ~180 ms per invocation. During Round 1, the test also inserted a burst of **5,000 rows** into `km_round1_burst_20261213` (about 11.3 MB including index and WAL overhead).
- **Promotion across rounds.** Round 1 ended with `cleanFiles = 9,907` (58.036 GB). Round 2 increased that to `cleanFiles = 9,970` (58.047 GB, up by 11.3 MB), confirming that files for the table written in the Round 1 burst were promoted to `clean` once they stabilized in Round 2.
- **Data loss check.** After recovery on target `node-b`, the sustained-write table had **`672 / 672` rows (`bad_digest = 0`)**, and the burst-write table had **`5,000 / 5,000` rows**. The original 50 GiB benchmark table still had 200 batches and 6,553,600 rows, and all 6 rows sampled by `ctid` across the table had matching `md5(payload)` values (**100%**). Both the original StatefulSet and Service kept their UIDs. Verification automatically removed the `.fast-meta.*.gz` sidecar files.
- **Downtime breakdown.** Of the 62 seconds of downtime, data-plane work (finding differences, final sync, and verification) took **12.6 seconds (20%)**. Actual rsync data transfer accounted for only ~2.7 seconds, with the rest spent starting, stopping, and cleaning up the one-shot mover Pods. Recreating and rebinding Kubernetes PVCs and cold-starting PostgreSQL/Patroni accounted for **49.4 seconds (80%)**.
- **Cluster network observation.** After the `node-a → node-b` test, a SQL query that stayed silent for 340 seconds when run through the Service timed out at the client after 400 seconds. Connecting directly to the Pod IP succeeded. With no pre-migration control under the same conditions, treat this as a separate investigation into the cluster's network idle timeout settings. The migration's data consistency checks passed.

## 8. Node access and confirmation that writes have stopped

- All runtime operations use the Kubernetes API and in-cluster mTLS. The machine running the CLI needs no node account, keys, SSH access, or container runtime socket access.
- Node migrations use `nodes.hostPath` for the shared local PV root and `nodes.overrides` for per-node overrides by name. Scan Pods mount the selected volume's exact directory read-only. If no root is specified, or if this is a Pod migration, the scanner mounts the PVC directly.
- Scan Pods run the mover directly. They gzip the volume manifest and write ordered chunks to the log. The client checks chunk order, compressed-stream integrity, and the container's termination state. It aborts if scan results are missing. The only permitted extra mount is an injected read-only time zone ConfigMap. Cleanup checks the operation identity and Pod UID first.
- Before eviction, the tool performs a LIST and starts a watch by Pod name, recording a starting point that can be replayed. On deletion, it checks the original UID, node, and container termination state. If exit evidence is missing, cutover stops so that a force-deleted Pod is never mistaken for a workload that has stopped writing.
- Image prewarming uses the nodes' image lists and temporary Pods. In private or offline environments, make sure nodes can obtain the required images.
