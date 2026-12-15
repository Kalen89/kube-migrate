# Migrating workload PVCs between StorageClasses

English | [简体中文](storage-class.zh-CN.md)

Use the `storage` command group to migrate the PVCs of a Deployment, DaemonSet, or StatefulSet within a Kubernetes cluster. Select the workload by name and specify the target StorageClass. If all PVCs to migrate use a single source StorageClass, omit `--from` to infer it. Specify `--from` when the PVCs use multiple source StorageClasses. The plan and state default to a separate file, `.kube-migrate/storage.json`. The command accepts only v4 checkpoints.

On the first run and on resumes before writes stop, the tool runs the `protocol` preflight on the consumer nodes and target volume binding nodes recorded in the plan. The preflight Pod runs without mounting workload volumes. An outdated image, missing protocol results, or a consumer moving to a different node blocks scale-down. After fixing an image issue, use `resume` with the original checkpoint. Review the plan again if a consumer changes nodes. For a source volume with no running consumer, the tool prefers to reuse a binding node that has already passed the check. If a PV has node affinity, the preflight Pod is scheduled under those constraints, and later copies and verification run on the node where the preflight passed.

```bash
kube-migrate storage plan -n app --workload sts/postgres \
  --to fast-storage --state .kube-migrate/postgres-storage.json

kube-migrate storage apply --allow-downtime \
  --state .kube-migrate/postgres-storage.json

kube-migrate storage status --state .kube-migrate/postgres-storage.json
kube-migrate storage verify --state .kube-migrate/postgres-storage.json
```

In an offline environment, add `--config migration.yaml` to `storage plan`. Planning validates the registry, image references, and image pull Secret references. For a registry that allows anonymous access, you can also use `--registry registry.example.com/migration`. See [how to push images from the release bundle](advanced-usage.md#private-registry-and-pull-credentials).

If execution or resume needs to create an image pull Secret automatically, the tool first uses a SelfSubjectAccessReview (SSAR) to check that it can create Secrets in the target namespace and get and delete the specific Secret. It reads registry credentials only after these checks pass. The tool skips reading credentials when it only needs to recreate the StatefulSet, start the workload, or verify the result.

`--workload` also accepts `deployment/NAME` and `daemonset/NAME`, abbreviated as `deploy/NAME` and `ds/NAME`. Planning inventories only the specified workload and the explicit or inferred source StorageClass. The plan lists the original PVCs and PVs and the StatefulSet volume claim templates to migrate.

## Set the target volume size

When you omit `--target-size`, each new PVC keeps the capacity request of its source PVC. Use `storage plan --target-size 50Gi` to set every target PVC in the migration to `50Gi`. This size also applies to StatefulSet volume claim templates that need to be recreated. `apply` and `resume` use the recorded size.

When you specify a target size, the tool starts separate read-only helper Pods to measure the source and target volumes while the workload is still online. Each Pod can run on the node where its volume resides. The tool uses the greater of actual disk usage and logical file size on the source, then estimates the required inodes from entries such as files and directories. If the target filesystem reports available inodes, the tool checks both bytes and inodes. Otherwise it logs a notice and compares bytes only. If a measurement fails or capacity is insufficient, the migration aborts with the workload still online.

A `ReadWriteOncePod` volume mounted by a workload Pod is unavailable for simultaneous measurement. On resume after an interruption, the tool cleans up any measurement Pods left by the migration. Data can still grow before writes stop. If the subsequent copy fails, the tool preserves the source PVC and its data and stops before rebinding. The target StorageClass may round the provisioned capacity up according to its driver's rules.

## Online precopy

`storage plan` enables `--precopy` by default. Once the target volume is ready, a copy helper syncs data to it while the workload keeps running. A source volume mounted on a single node uses a helper on that same node. Volumes with no consumer node and `ReadWriteOncePod` volumes, which allow writes from only one Pod, skip the online stage. Use `--precopy=false` to proceed directly to write shutdown.

`--precopy-rounds` defaults to 1 and accepts 1–20. If many files change during the first round, specify `--precopy-rounds 2`. `--precopy-threshold` defaults to 0, so write shutdown begins after the configured rounds finish. Set a positive duration of up to 1 hour to allow write shutdown as soon as a successful round's rsync runtime is at or below the threshold. If the rounds run out without meeting the threshold, the workload stays online. Use `storage resume` to try again. Resuming after an interruption in the online stage refreshes volumes that were already marked ready.

## Execution sequence

1. Keep the workload online while validating the copy image configuration and rechecking the source PVC inventory. Provision a new target volume for each source PVC, then check binding identity and node topology. The source and target StorageClasses can use different provisioners.
2. Finish the planned online precopy and confirm that Pods can be watched in the target namespace, then stop the selected workload. Scale Deployments and StatefulSets to zero. For a DaemonSet, use a temporary node selector to stop all its Pods.
3. After writes stop, perform the final sync using the `--verification-mode` recorded in the checkpoint. The default, `auto`, selects `strict` when the total PVC request is `<= 10 GiB` and `fast` above that. `strict` runs full-volume `--checksum --fsync`. `fast` uses short-lived, read-only `kube-migrate-mover meta-scan` Pods to collect metadata from both sides without SSH. It filters out files verified to be unchanged since online precopy and runs `--ignore-times --fsync --delete` only on changed files. If any prerequisite fails, it automatically falls back to full-volume `--checksum`. Two read-only `mover verify` Pods then check the source and target in parallel. `strict` compares full content digests and `fast` compares directory structure digests. Missing or mismatched results block rebinding. Resolve the issue and retry with `storage resume`. Once every volume passes and the helper Pods release them, set the source and target PVs to `Retain`, remove the temporary PVCs, and reserve each target PV for the original PVC name. Confirm the reservations again and catch up from the Pod watch checkpoint before replacing the original PVCs.
4. If a volume claim template changes, recreate the StatefulSet under its original name, keeping the template names and Pod ordinals. Retained PVCs in the source StorageClass are included in the migration. Updated templates use the target StorageClass for later scale-outs. Restore the workload and verify readiness and PVC bindings.

## Prerequisites and limits

- Source PVCs must be bound to writable Filesystem volumes. The target StorageClass must support dynamic provisioning and supply the requested capacity and access modes. Target PV topology must allow mounts from the original consumer nodes.
- A PVC used on multiple nodes requires `ReadWriteMany`. Planning rejects PVCs used by other workloads, controllers with an HPA, and StatefulSets that delete PVCs on scale-down or deletion. To recreate its volume claim templates, a StatefulSet must be managed independently, have no additional finalizers, and have all existing Pods on the current revision. Complete partitioned rolling updates before migration if they still leave Pods on an older revision.
- You need permissions to manage the workload, PVCs, PVs, copy Pods, Services, Secrets, and migration Leases and to watch Pods in the target namespace. Reading `pods/log` is required for live progress and for metadata manifests in fast mode. The helper images must be pullable or cached on the nodes. Specify them with `--helper-image` and `--mover-image`.
- Every node where the helpers can be scheduled must have access to the current `kube-migrate-mover:v0.4.0` image. Scan Pods return digests through container termination messages.
- Online precopy defaults to a per-stream rsync limit of 256 MiB/s (262144 KiB/s). Set it in KiB/s with `--rsync-bandwidth-limit`, or use 0 to remove the online limit. Final sync after writes stop, retries, and direct offline copies all run without a bandwidth limit. Use `--rsync-compress` to enable native rsync compression.

## Resume after an interruption

If a temporary failure interrupts the migration, resume with the same state file. Once writes stop, the workload stays stopped until all volumes have switched.

```bash
kube-migrate storage resume --allow-downtime \
  --state .kube-migrate/postgres-storage.json
```

If a source PVC is added or replaced before writes stop, generate a new plan. After writes stop, the migration halts if it detects such a change or the workload's `generation` changes. Older execution checkpoints that lack the `generation` recorded at write shutdown also require manual review. Before taking action, confirm which PV is bound to each PVC and where data is being written.

On resume, the tool restarts the Pod watch from the `resourceVersion` recorded in the state file, so it can also check Pods that appeared briefly and exited. If it finds a Pod that may have written to a source volume, it resyncs any affected volume whose rebinding has yet to begin. If the watch history expires, it resyncs previously copied volumes before rebinding. If a PVC may have received writes during rebinding, or if any PVC has begun rebinding and the watch history is missing, the tool pauses and preserves the source PVs for manual review.

The old PVs and their data are available for manual recovery or later cleanup. Once writes begin on the target, the old PVs retain the data as of the migration. If you manage the StatefulSet with Helm or GitOps, update the declared volume claim templates with the target StorageClass and size.

## To do

- [ ] Evaluate ways to enforce write shutdown at the application writer or storage backend. The mechanism needs to cover writes between the Pod watch checkpoint and the end of rebinding, as well as writes that access storage directly without a Pod.
