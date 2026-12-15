# Migrating workload Pods and PVCs

English | [简体中文](workloads.zh-CN.md)

The tool has a single migration workflow for moving selected workload instances and their data. You decide separately when to take the source machine offline, how to replace nodes, and whether to change control-plane roles or cluster membership.

## Usage

The `--mode workloads` and `--source-policy keep-running` flags are no longer required. The `agent` and `isolate` commands are unavailable.

```sh
./kube-migrate-linux-amd64 node plan \
  --namespace app \
  --source worker-old \
  --target worker-new \
  --kubeconfig /etc/rancher/k3s/k3s.yaml \
  --config examples/workloads.yaml \
  --state /opt/node-migration/business/state.json

./kube-migrate-linux-amd64 node apply --state /opt/node-migration/business/state.json --allow-downtime
./kube-migrate-linux-amd64 node verify --state /opt/node-migration/business/state.json
```

You can include or exclude namespaces. When you specify `--namespace`, only the listed namespaces are included. Otherwise, the tool uses the exclusion list, which includes `kube-system` by default. Add namespaces to that list with `--exclude-namespace`. The workload inventory excludes DaemonSet and static Pods. Both nodes can have control-plane role labels. The target must be schedulable and satisfy the workload's `nodeSelector`, affinity rules, and taint tolerations.

To migrate a single instance, use `pod plan -n infra --pod postgres-0 --target worker-new`. When you omit `--source`, the tool looks up the Pod's current node. You can also set `namespaces: [infra]` and `pod: postgres-0` in the configuration file. CLI values take precedence. `node plan` inventories instances by namespace and rejects single-Pod selection.

The selected Pod must be present on the source node, be Ready, and belong to a supported controller. Planning rejects DaemonSet Pods, static Pods, and other unsupported instances. All PVCs for the selected Pod move together. The migration skips other instances in the namespace while still checking for shared PVCs, capacity, the health of other replicas, and scheduling constraints. The plan records the original Pod UID, so execution and resume stay tied to that Pod even if another Pod takes its name. The text plan and status output show `Selected Pod: namespace/name`. The JSON report records the selection in `pod`.

Deployment Pods with PVCs are supported only for single-replica Deployments. The selected Pod must be the only Pod that references its PVCs, and its PVC list must match the controller template so the replacement mounts every migrated volume. The template must exclude `hostPath` and `ephemeral` volumes because the replacement would mount those unchecked sources as-is. A PVC can have no owner or be owned by the original Deployment or a supported parent resource. The tool creates the replacement Pod from the original ReplicaSet template and assigns it to that ReplicaSet. The Deployment keeps its existing template and replica count. Multi-replica Deployments that share a PVC are unsupported.

Replacement Deployment Pods use `<original ReplicaSet name>-<5-character suffix>`, for example `web-6d89c94f5b-k7m2q`. This preserves the workload and revision prefix and uses the same alphanumeric character set as Kubernetes-generated Pod names. The tool derives the suffix from the migration task, ReplicaSet, and original Pod identity and persists it before creation. On resume, it reuses the name and checks ownership and UID. The tool checks for a name conflict in the namespace during planning and again before execution. If the name is taken, generate a new plan. The full name is at most 63 characters, so the tool truncates longer ReplicaSet prefixes. Even when an earlier migration created the source Pod with a `km-move-*` name, the new name uses the original ReplicaSet prefix. StatefulSet Pods retain their original names. Temporary admission guard resources use names reserved by the tool.

## Execution sequence

1. Inventory source instances, controllers, and PVCs. Check identity, permissions, capacity, and admission. Use Node image lists and temporary prewarming Pods to prepare images. Both nodes need the mover image, and the target also needs the helper and workload images. Prewarming and scanning run before writes stop even when online precopy is disabled.
2. Temporarily cordon the source node to prevent other new Pods from being scheduled there. Use a Lease and node reservation markers to prevent conflicting migrations.
3. Precopy every volume for the current instance while the source instance is running, then recheck the health of the other replicas.
4. Add a temporary admission guard for `CREATE` requests that targets only the current instance. Use server-side dry runs to verify that the new rule rejects creation of the Pod and each PVC. An RBAC denial does not establish that the guard works.
5. Recheck scheduling constraints before eviction. Use a name-filtered `LIST` to get the current resource version, start watching the Pod, and record the watch starting point. Evict the original Pod by UID, honoring its PodDisruptionBudget (PDB). Proceed only after receiving a deletion event for the same UID on the same source node, confirming that the Pod is in a terminal phase and the original workload containers have termination records, and checking that the source node is still healthy. If force deletion, an unreachable node, or expired watch history prevents confirmation, keep the guard in place and stop before cutover.
6. After writes stop, run the final sync, remove extra files from the target, and verify the result. In `fast` mode, the sync uses the metadata guard to filter files when its prerequisites hold and falls back to full-volume `--checksum` otherwise. In `strict` mode, the sync uses full-volume `--checksum`. Both modes add `--fsync` to the final sync. After syncing, both modes read the source and target in parallel. `strict` compares full content digests, and `fast` compares filesystem structure digests without reading file contents. Every PVC for the instance must pass verification before any PVC can be rebound.
7. Start the target instance once all PVCs with their original names are bound to the target PVs. For a StatefulSet with PVCs, lifting the guard lets the original controller recreate the Pod with its original ordinal. If the controller has yet to create the Pod, the tool updates a temporary top-level annotation to trigger reconciliation, retrying at intervals of at least 15 seconds. For a StatefulSet with no PVCs and no `volumeClaimTemplates` that is outside a rolling update, the tool creates the Pod directly on the target node from the controller template with the original ordinal while the guard is active. It preserves revision and identity labels, `hostname`, and `subdomain`, leaves ephemeral data such as `emptyDir` behind, and lifts the guard once the Pod is Ready. The original ReplicaSet owns the replacement Deployment Pod.
8. Wait for the current instance and the other replicas to be Ready before moving to the next instance. When the migration finishes, remove its temporary guards and reservation markers and restore the source node's original scheduling state.

Operations outside this workflow include deleting Node objects, adding `NoExecute` taints that evict other Pods, stopping K3s, Agent, or kubelet services, and changing node roles or membership. The controller template gains no permanent pinning to the target. Future replacements of instances without volumes follow the original configuration, while migrated local PVs are bound to the target node. The tool also leaves Deployment templates for Pods with PVCs intact. If the template's `nodeSelector` or affinity still pins the Pod to the source node, future replacements will be unschedulable because the PV is bound to the target node. Update the template after migration in this case. With no node pinning in the template, the PV's node affinity places replacement Pods on the target.

The filesystem preflight reads path and allocation information to estimate the remaining growth from existing target copies and the space and inodes needed for rsync temporary files when volumes are copied serially. For each target filesystem, it adds the growth estimates across volumes and adds the largest temporary peak from a single copy. It excludes space that future deletions may free and counts only blocks already allocated to sparse files as reusable. The check measures currently available space. You still need post-stop verification and enough space for future workload writes.

The node capacity check estimates the remaining peak demand for the confirmed instances and serial stages, accounting for init containers, restartable init sidecars, and Pod overhead. It deduplicates replacement and helper Pods already created on the target for this migration by identity. The namespace quota check uses peak requests, limits, and Pod counts needed by helpers and workload replacements, along with all temporary PVCs. Node reserves count only at the node level. The check also accounts for the current LimitRange defaults and resource and storage bounds.

The annotation key used to trigger reconciliation identifies the migration operation and instance. Only the StatefulSet's top-level `metadata` is patched, leaving `replicas` and the Pod template intact. The tool removes the annotation once the Pod is created. On resume it can recover annotations left by the same operation, and it stops if another client holds the annotation or if the StatefulSet's UID or Spec changes. The patch uses optimistic locking with `resourceVersion`. On conflict, the tool reads the object again and preserves other annotations.

Pod creation, scheduling, container startup, and readiness each have their own logs and timings and share one `waitTimeout` deadline. In `strict` mode, source digest computation, final sync and helper release, and target digest computation are timed separately. In `fast` mode, final sync and structure verification are timed separately. At stage start, the tool atomically refreshes the redacted `ActiveStage`. At stage end, it appends to `Events` and restores the parent stage. You can read `.report.json` while the command is running. When transaction fields change, the tool writes the private checkpoint synchronously and calls `fsync` on the file and directory before refreshing the report and proceeding. Changes only to the stage, events, or update time replace just the report, which can be regenerated. The tool avoids rewriting the full private checkpoint for these updates and performs no background saves. `status` shows the last private transaction checkpoint. Use the report for live progress. After an unexpected process exit, the report may still show the last active stage or be missing recent progress records. Check the timestamps and logs.

## Resuming after a failure

```sh
./kube-migrate-linux-amd64 node status --state /opt/node-migration/business/state.json --json
./kube-migrate-linux-amd64 node resume --state /opt/node-migration/business/state.json --allow-downtime
```

If the original instance is still Ready and termination has yet to begin, the tool attempts to remove the guards it knows it added. After termination or write shutdown begins, a failure leaves the current guard and checkpoint in place and stops the batch before the next instance. Volumes already rebound keep their new bindings. The instance starts only after all its volumes have switched. Once the target may have accepted writes, the tool blocks another offline copy and any automatic rollback to the old data.

The current version rejects checkpoints that record replacement Pod names under the old naming rules (`km-move-*` or a 12-character digest suffix) when reading, applying, or resuming them. Use the original version to inspect these tasks. Existing Pods keep their names and are left in place.

With online precopy enabled, resuming from a preparation or write shutdown checkpoint reruns the precopy policy for all volumes if the original Pod still has the same UID, is Ready, and has no deletion timestamp. The tool then repeats the checks before stopping writes, so an old threshold result cannot be reused. Once the original Pod begins terminating or has exited, resume proceeds without returning to online precopy.

If verification finds a mismatch after the final sync, either in the `strict` content digests or the `fast` structure comparison, the tool records the failure and stops. After resolving the cause, run `resume` with the original checkpoint. The tool reruns the final sync and verification only if source writes are still stopped, the original PVC bindings and the state of all volumes for the instance are unchanged, there are no additional consumers, and rebinding and startup have yet to begin. Once any volume enters cutover or the target may have accepted writes, the tool blocks a resync that would overwrite target data.

Before removing copy helpers, the tool records the name, kind, and UID of the Pod, Service, and Secret used for the copy round. If deletion is interrupted, `resume` can finish removing the remaining resources confirmed to belong to this operation. After a normal `resourceVersion` update, it revalidates the resource and retries. It stops if it encounters a resource with the same name but a different identity, an unknown object, or a change in ownership. Cleanup stays within the recorded scope. Keep the checkpoint and related resources for verification. Use the original version to finish in-progress tasks created with the old copy backend.

New plans default to 1 online precopy round with a per-stream rsync bandwidth limit of 256 MiB/s (`rsyncBandwidthLimit: 262144`). Override it in YAML or with `plan --rsync-bandwidth-limit`. Set it explicitly to `0` for unlimited bandwidth during online precopy. Final sync after writes stop, retries, and direct offline copies all run without a bandwidth limit. Directory scans, checksum comparisons, and digest verification still read from disk. The target rsync defaults to a memory request of 256Mi and a limit of 2Gi.

On resume, use `--rsync-bandwidth-limit 262144` to set the per-stream bandwidth limit for newly started online precopy rounds to 256 MiB/s. Use `--rsync-memory-limit 4Gi` to adjust the target rsync memory limit for newly started copies. Omitted values are taken from the checkpoint. When you provide both values, the tool validates and saves them together. Copies already in progress keep their startup settings, and completed copies remain available for reuse.

Taking the old machine offline is a separate operator action. After migration, `verify` checks the target instance, controller, target PVCs and PVs, and verification records. It can run with the source machine offline, and you can remove the source Node object or the old PV independently.

Node and single-Pod migrations accept only v14 checkpoints. Execution stops if a node hostname, volume identity, or verification record is missing. Regenerate older plans.

## Permissions and verification limits

The tool requires the v1 ValidatingAdmissionPolicy API, permissions to manage the selected resources and temporary guards, permission to patch StatefulSet `metadata`, and impersonation permissions for dry runs under a separate identity. Before migration, it tests the reconciliation annotation patch with a server-side dry run. It leaves the source instance running if the required permissions are missing. CLI probes use the controller identity and impersonate the `system:masters` group exclusively for authorization checks and dry runs. They create no actual probe Pods and grant no RBAC permissions.

The scheduling preflight checks current target Node constraints and explicit `hostPort` conflicts. It rejects required Pod affinity or anti-affinity and hard topology spread constraints. Final placement depends on the Kubernetes API and scheduler. The admission guard dry run uses a separate identity to check that the guard rejects the request. Future workload Pods still need to pass webhooks, scoped quotas, and any other admission checks.

Migration uses the Kubernetes API. The workload namespace must allow `watch pods` and `create pods/eviction`. The mover image includes the scanner, which returns volume inventories via `get pods/log`. Parallel inventory and verification each require a temporary read-only Pod on the source and target.

During eviction, the tool checks the original Pod UID, node, and deletion event. The Pod must reach `Succeeded` or `Failed`, and workload containers, long-running sidecars, and ephemeral containers must have termination records. If an older cluster returns only `Running` and partial container status, the tool pauses even if the original Pod has disappeared. Test normal eviction on a test cluster running that version before attempting a workload cutover.

Set the scan directory for `node` in the [configuration file](../examples/migration.yaml). With an empty root directory, the scanner mounts the PVC. With a root directory configured, the scanner validates the path and mounts only the corresponding local or `hostPath` PV directory beneath that root. The StorageClass continues provisioning at its configured location. If directories differ by node, configure them by Node name in `nodes.overrides`. The selected namespace must allow the read-only `hostPath` mount, and trusted administrators should control the directory tree. The copy stage always uses PVCs on both sides.

Pod readiness alone leaves middleware replication, quorum, and the ability to serve requests unverified. Optional HTTP `healthChecks` supplement readiness checks. Decide whether to take the source node offline based on the cluster and its operating environment.
