# Changelog

English | [简体中文](CHANGELOG.zh-CN.md)

## Unreleased

- All migrations now run through the Kubernetes API and in-cluster mTLS. SSH logins, private keys, ports, host fingerprint configuration, and node runtime connections have been removed. Distribute images in advance for offline environments.
- Node migrations support a shared root directory through `nodes.hostPath` and per-node overrides through `nodes.overrides.<node-name>.hostPath`. The scanner mounts only the selected volume's directory, read-only. It mounts PVCs directly when the root is left empty or when migrating a single Pod.
- Node and Pod migrations use Pod watches and eviction to confirm that writes have stopped. Preflight checks now require `watch pods` and `create pods/eviction`, plus `get pods/log` when scanning volumes.
- All precopy settings now live under `precopy`, including `enabled`, `rounds`, `threshold`, `minBytes`, and `minFiles`. The previous flat configuration is no longer supported.
- `node`, `pod`, and `storage` run 1 online precopy round by default at 256 MiB/s per stream. Use `--precopy-rounds 2` for write-heavy workloads. Transfers run without a bandwidth limit once writes stop.
- The current release accepts only v14 checkpoints for Node and single-Pod migrations, v4 checkpoints for storage migrations, and the mover v0.4.0 protocol. Legacy commands, configuration aliases, and checkpoint conversion have been removed. Use `pod plan` to select a single instance and `config print defaults` to get the configuration.
- The source and target are verified in parallel after final sync. Missing or mismatched full-content or structural digests block rebinding. Report refresh failures produce a warning. Failure to write the private checkpoint still aborts the operation.
- All volume copies use the built-in mTLS mover. The legacy pv-migrate command, image settings, and offline archives have been removed. Finish in-flight migrations created with the old backend using the original version.
- Mover v0.4.0 includes volume scanning and mount checks. The running image must report protocol 4 and identify mTLS as its transport. A protocol mismatch aborts the migration before writes stop.
- Read-only scans allow admission controllers to inject a read-only time zone ConfigMap. If Pod creation times out, cleanup checks the operation, command, and mounts to confirm the Pod's identity, then deletes it by UID.
- Added `images push` to publish the embedded dual-architecture BusyBox and mover images to an HTTPS registry. The command checks both target tags before pushing, skips matching digests, and reads the tags back to verify the upload.
- `registry.auth` accepts `dockerConfig: true` or a `username` and `password`. Omit it for anonymous registries. Planning validates the registry and its association with the images. The helper and mover can reference existing pull Secrets independently. If execution needs a temporary Secret, it checks permissions by namespace and Secret name before loading credentials.

### Upgrade checklist

1. Finish all in-flight migrations with the original binary and images, and keep the original checkpoints. The new version neither looks for legacy default state directories nor converts old checkpoints.
2. Review scheduled tasks, pipelines, and operations scripts. Replace `node plan --pod` with `pod plan --pod`. Use subcommands under `pod`, `node`, or `storage` and remove legacy top-level invocations and pv-migrate flags.
3. Run `kube-migrate config print defaults` to generate a new configuration and fill in `precopy` and `nodes` as needed. Remove flat precopy fields, SSH settings, `filesystemHelper`, and `--filesystem-helper`.
4. Distribute the same mover version to all relevant nodes and update custom image references. Confirm that you can read Pod logs in the workload namespace, then run `plan` again and review the migration scope. You can remove `pods/exec` grants that were used only by this tool.

## 0.1.0

- Added single-file releases for Linux x86_64 and ARM64 with a pinned pv-migrate version, a dual-architecture filesystem helper, and three default helper images. Before writes stop, the tool imports missing default helper images on the nodes and reuses any usable images already present. External tool paths and custom image settings remain supported.
- Unified migration logging. Interactive terminals show live progress, and redirected output automatically switches to append-only text. Use `--progress` and `--verbose` to control output. Detailed logs retain records from the underlying tools and migration phases.
- Grouped results by instance and PVC, with final states shown as ready or complete. Failures show the reason, the last observed state, and how to resume in one place. Checkpoint and JSON output compatibility is preserved.
- Added `plan`, `apply`, `resume`, `status`, and `verify`. The usual workflow is `plan` followed by `apply`, with automatic verification at the end.
- Added `config print defaults` to print the static default YAML used by `plan`. Redirect the output to a file and edit it as needed.
- Added namespace allowlists and denylists. When an allowlist is present, it takes precedence. Otherwise the denylist filters the scope and excludes `kube-system` by default.
- Added `plan --namespace <namespace> --pod <name>` and the YAML `pod` key to move one instance and all its PVCs together. Omitting the Pod preserves the original scope behavior. An invalid instance or explicitly empty value blocks planning. Resuming uses the originally selected instance identity.
- Automatically detects cluster credentials and release bundle dependencies, creates a private operation directory by default, and uses the standard SSH known_hosts file.
- The root `main.go` is the entry point, `cmd/` defines subcommands, and the filesystem helper lives separately under `tools/`.
- Supports Deployments without PVCs and multi-replica StatefulSets with multiple PVCs per instance. The original controllers and other replicas are preserved.
- Replacement Deployment Pods retain the original ReplicaSet name prefix and use a fixed five-character suffix that matches native Pod naming, with a limit on the total length. The tool rejects target name collisions during planning and before execution. Checkpoints with legacy replacement names are incompatible. StatefulSet names and temporary guard resources are unchanged.
- Supports online precopy with a required number of successful rounds or an explicit sync-duration condition, plus a per-stream rsync bandwidth limit.
- New plans cap each rsync stream at 50 MiB/s (51200 KiB/s) by default. Override this in YAML or on the command line. An explicit `0` removes the limit. Existing checkpoints retain their original configuration.
- `resume --rsync-bandwidth-limit` atomically saves the bandwidth limit for subsequent copies, preserving checkpoint progress and existing Jobs. Omit the flag to keep the previous value, or pass `0` to remove the limit.
- After writes stop, runs a final checksum sync and verifies full digests. The tool switches the original-name PVCs only after every volume passes verification and retains the old PVs and their data.
- Controls cutover and recovery through PDB-aware eviction, admission guards for CREATE requests, source container exit confirmation, UID validation, and durable checkpoints.
- After lifting the guard, triggers StatefulSet reconciliation and removes migration-specific annotations, preserving the original spec, Pod template, and replica count.
- Reports progress and elapsed time separately for copy verification, Pod creation, scheduling, container startup, and readiness. Refreshes the redacted report as the checkpoint is updated.
- Provides image prewarming, capacity and filesystem preflight checks, optional HTTP health checks, and offline release bundles.
- Groups auxiliary services under `helper`, `sshd`, and `rsync`, with `image` and `resources` in each group. Legacy image settings remain supported.
- Consolidates capacity reservations under `reserve.cpu`, `reserve.memory`, and `reserve.pods`, while preserving compatibility with the original top-level fields.
- Applies custom CPU and memory requests and limits to the actual helper Pods and to capacity and namespace quota preflight checks. Saves the values in the checkpoint for resumption.
- Restores the source node's original scheduling state after migration. Node retirement and control-plane membership changes are left to the operator.
- `--version` reports the source commit, UTC build time, and current checkpoint format. New checkpoints use format 9 and save and validate the selected Pod. Workload migration checkpoints in formats 6, 7, and 8 can still be read.
- Offline packaging reuses the pinned runtime dependency digests. It checks both architecture archives and their executable entries, the main binary's build metadata, and the release bundle's file list and contents, then generates `.sha256` checksum files.
- The instructions for running from source now use `make build` followed by the binary under `bin/`. Running with `go run` requires explicit paths to the helper and copy tool.
- Tests verify a unique token written once before migration and its SHA-256 digest. Container startup leaves the verification data intact. The tests make the limits of xattr, hard link, and special-file support explicit.
- A final digest mismatch can be retried from the original checkpoint. The tool scans and syncs again after confirming that writes are still stopped, the original bindings are intact, there are no consumers, and cutover has yet to start. Targets that have already switched over or started are protected from overwrites.
- Copy resource cleanup persists UIDs and ownership before deleting resources. After an interruption, cleanup can resume for confirmed resources belonging to the operation and refuses same-name replacements or unknown resources. On a resource version conflict caused by a normal controller update, the tool revalidates the resource, saves its version, and retries a limited number of times.
- When resuming during preparation or write quiescence, reruns precopy if it is enabled and the original instance is still online. Before eviction, rechecks target-node constraints and hostPort conflicts. When precopy is disabled, the original instance can keep using the source volume.
- Prewarms images on the nodes that will run them. The source gets sshd, and the target gets workload, helper, and rsync images. The copy images are still prepared first when the source is already cordoned or precopy is disabled.
- Added `parallelDigest` and `--parallel-digest`, disabled by default. When enabled, reads both full digests concurrently after the final checksum sync, with the same verification requirements.
- Coalesces full private checkpoint writes for changes limited to phases, events, or update timestamps and atomically refreshes only the rebuildable report. For any transactional change, the tool still calls fsync on the private checkpoint and its directory before updating the report.
- On resume, disk preflight checks use existing target allocations to estimate remaining growth and peak scratch space for serial rsync transfers, avoiding a second full-volume free-space requirement. Space from future deletions and unallocated regions of sparse files is excluded from the available-space calculation.
- Calculates node capacity based on the current migration phase and actual Pod identities, including init containers, sidecars, and Pod overhead. Checks namespace quota separately from node reserves, using the actual peak helper Pod count and temporary PVCs and accounting for LimitRange defaults and bounds.
- Refreshes target-node constraints and explicit hostPort conflict checks at planning, execution, and before eviction. Rejects required Pod affinity or anti-affinity and hard topology spread constraints. Final admission and placement remain subject to the Kubernetes API and scheduler.

- In highly available clusters, admission protection rediscovers API servers at every preflight and before writes stop, then verifies the policy on each endpoint. This prevents a controller from racing ahead to recreate a replica through an endpoint that was never checked.
