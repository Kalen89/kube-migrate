# Quick E2E Validation for All Three Migration Paths

English | [简体中文](e2e.zh-CN.md)

Run `kube-migrate-e2e` once on a test cluster to verify single-Pod migration, batch migration from a node, and migration between StorageClasses. The test invokes the `kube-migrate` release binary under test. It runs `plan → apply → verify` for each path, then independently checks volume bindings and data.

> **Run only on a test cluster where you can temporarily stop writes and change scheduling.** The test creates a dedicated namespace and automatically passes `--allow-downtime` for the selected test instances. During migration, scheduling new Pods on the source node is temporarily disabled, and temporary admission guards are installed in the cluster. Workloads in other namespaces are excluded from migration. Run this test with no other migration tasks in progress.

## Run on a Test Cluster

The following example runs on a Linux AMD64 host with `worker-old` as the source node and `worker-new` as the target. If you already have both executables, change to the writable directory that contains them. If you have the source code only, follow the steps to [build the test binary](#build-the-test-binary).

If you received the standalone validation package `kube-migrate-e2e-linux-amd64.tar.gz`, extract it into a new directory and verify both binaries against the supplied checksums. The standard release package ships separately from the E2E binary.

```bash
RUN_DIR=$(mktemp -d ./km-check-XXXXXXXX)
tar -xzf kube-migrate-e2e-linux-amd64.tar.gz -C "$RUN_DIR"
cd "$RUN_DIR"
sha256sum -c SHA256SUMS
```

Once both files show `OK`, run the following command.

```bash
./kube-migrate-e2e-linux-amd64 \
  -kubeconfig /etc/rancher/k3s/k3s.yaml \
  -source worker-old \
  -target worker-new \
  -host-path /var/lib/rancher/k3s/storage
```

The test uses `./kube-migrate-linux-amd64` from the current directory by default. If the main binary has a different name, add `-binary ./kube-migrate`. The runner can execute the test without Go or login access to either worker node.

**Check the exit code and output markers.** The run passes only if all four markers appear and the process exits with code 0. If a step fails, the remaining tests stop.

| Output marker | Pass criteria |
| --- | --- |
| `PASS pod` | Only `single-0` moves to `worker-new`. The two batch instances stay on `worker-old` and retain their Pod and volume identities |
| `PASS node` | Both `batch-a-0` and `batch-b-0` move to `worker-new`, while `single-0` stays as it was |
| `PASS storage` | The StatefulSet volume template, PVC, and PV for `single` all use the target StorageClass. The two batch instances stay as they were |
| `PASS cleanup` | The temporary namespace and all seven test PVs are gone. The test has requested deletion of any temporary StorageClass it created |

The test creates three single-replica StatefulSets, each requesting a 1 GiB volume. After confirming that each PVC and dynamically provisioned PV belongs to the current run, it starts a temporary Pod on the same node to write 4 MiB of random data. Later checks mount the volumes read-only and obtain SHA-256 digests through Pod logs without using `pods/exec`. The Pod and Node stages force online precopy for the small volumes. Before each migration, the test checks the scope of the plan. Afterward it checks node schedulability, Pod readiness, preservation of the original PVC names, the UIDs of the updated Pods, PVCs, and PVs, and the SHA-256 digests of all three files. During the StorageClass stage, the storage backend and scheduler determine the final node placement.

## Build the Test Binary

Run these commands from the root of the source repository. If you already have the matching release binary, run only the first command.

```bash
make e2e BUILD_ARCH=amd64
make build BUILD_ARCH=amd64
```

- `make e2e` compiles the test binary without connecting to a cluster. A regular `go test ./...` run skips live migrations.
- `make build` requires the project image archives in `bin/images`. If they are missing, follow the [project build instructions](../README.md). The command produces `bin/kube-migrate`. When testing that file, add `-binary ./kube-migrate`. The default binary name matches the release file `bin/kube-migrate-linux-amd64`.
- Place `bin/kube-migrate-e2e-linux-amd64` and the main binary under test in the same directory on the runner. On an ARM64 runner, replace `amd64` with `arm64` in the build and run commands. Run `./kube-migrate-e2e-linux-amd64 -help` to list the options.

## Use a Different Test Environment

- Pass exactly one kubeconfig file explicitly with `-kubeconfig`. The test uses that file's current context. It needs cluster permissions to create, inspect, and clean up test resources and to carry out each migration. These include reading Pod logs, evicting Pods, installing temporary admission guards, changing node scheduling, and updating PV reclaim policies.
- Use two distinct Kubernetes Node names for `-source` and `-target`. Both nodes must run Linux on the same architecture, be Ready and schedulable, and be able to pull the project's default BusyBox and mover images or have them cached already.
- The source StorageClass must be `local-path`, with the `rancher.io/local-path` provisioner, `WaitForFirstConsumer` binding mode, and the `Delete` reclaim policy. Allow enough capacity for three source volumes and four new volumes.
- Use `-host-path` to specify the common parent directory of the local PVs on both nodes for read-only scans in Node mode. Node mode scans through the PVC when this flag is omitted. Pod mode always scans through the PVC.
- If the cluster has only one StorageClass, the test creates a temporary class using the same provisioner and parameters as `local-path`. This tests copying, rebinding, and template updates across classes on the same backend. Compatibility between different CSI drivers requires a separate run with another backend. Add `-to fast-storage`, replacing `fast-storage` with an existing StorageClass that supports dynamic provisioning and uses the `Delete` reclaim policy. The test leaves that existing StorageClass in place.

## Inspect Logs and Troubleshoot Failures

At startup, the test prints `namespace=km-e2e-…` and `logs=…`. It keeps the logs and checkpoints for each step in a private directory of the same name under the current directory. Keep the checkpoints private because they may contain workload configuration. Substitute the directory from the actual output below, and set `MODE` to `node`, `pod`, or `storage` according to the failed stage.

```bash
NS=km-e2e-123456789
MODE=node
KCFG=/etc/rancher/k3s/k3s.yaml
ls -l "$NS"
kubectl --kubeconfig "$KCFG" get nodes
kubectl --kubeconfig "$KCFG" -n "$NS" get sts,pod,pvc -o wide
kubectl --kubeconfig "$KCFG" -n "$NS" get events --sort-by=.lastTimestamp
```

If a checkpoint exists, check progress and read the log for the failed step.

```bash
./kube-migrate-linux-amd64 "$MODE" status --state "$NS/$MODE.json"
tail -n 50 "$NS/$MODE-apply.log"
```

- **Resource creation or planning fails.** Start by checking images, permissions, nodes, the StorageClass, and directories. Run `status` only if the checkpoint exists.
- **Migration is interrupted.** Preserve the current directory and cluster state. Check whether the source node is schedulable and whether admission guards are in place. Follow the [recovery guide](advanced-usage.md) with the original binary version and checkpoint. Running E2E again starts a new run in a new namespace.
- **Cleanup fails.** Use the logs to check each PV's name, UID, and binding. Migration sets the volume reclaim policy to `Retain`, so deleting the namespace alone can leave data behind. Avoid bulk deletion of `Released` volumes in the cluster. On a successful run, cleanup restores the `Delete` policy only on test PVs that were recorded and whose identities were verified. The storage provisioner then reclaims them.

The full run times out after 30 minutes. It checks the migration workflow and the contents of small files. Database consistency, continuous writes, recovery from failure, and large-volume performance require dedicated tests.
