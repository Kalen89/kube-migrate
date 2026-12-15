# kube-migrate Permissions Checklist

English | [简体中文](permissions.zh-CN.md)

Permissions are divided among the kubeconfig identity that runs the command, the registry account, and the helper containers. The tables below reflect the API calls in the current code and can be used for pre-deployment review. Choose a migration path, then check the permissions for your workload type, volumes, and authentication method. Keep these grants separate from long-lived application accounts.

## Scope by Command

| Command | Access required |
| --- | --- |
| `config print defaults` and `status` for all three migration paths | Local configuration or checkpoints only |
| `images push` | Reads the local release binary and the selected credentials and accesses the target registry. Runs without a kubeconfig or Docker daemon |
| `pod plan`, `node plan` | Reads cluster resources, runs identity and access reviews, and submits server-side dry runs. The dry runs leave workload changes unpersisted and still require the corresponding write and impersonation permissions |
| `storage plan` | Reads workloads, volume usage within the namespace, and cluster-scoped storage resources. Runs without impersonation |
| `apply`, `resume` | Reads and writes resources according to the migration stage. Use the same dedicated identity for the initial run and any resumption. The Pod and Node paths check the executor's username |
| `verify` | Reads cluster resources and rechecks the checkpoint. Uses the existing images and needs no temporary pull Secrets |

**Review two sensitive permissions first.** Pod and Node admission probes impersonate the `system:masters` group. This group can bypass RBAC checks. Treat it as cluster-admin access and avoid granting it to ordinary accounts on a long-term basis. StorageClass-only migrations run without this permission. The other sensitive permission is `list secrets` when copying volumes because it exposes the contents of Secrets in the workload namespace. The copy channel needs a temporary mTLS Secret even when the registry allows anonymous pulls.

## Pod and Node

Both paths use the same instance migration engine. Even when you specify a single Pod, the tool inventories resources across namespaces and temporarily disables scheduling on the source node during execution. In the table, `core` refers to the core API group, written as `""` in RBAC.

| Phase and scope | API group and resource | Verbs and conditions |
| --- | --- | --- |
| Plan, cluster | `nodes` and `namespaces` in `core` | `get` the source node, target node, and `kube-system` namespace |
| Plan, all namespaces | `core/pods`, `apps/daemonsets`, `autoscaling/horizontalpodautoscalers` | `list` to check capacity, scheduling coverage, and autoscaling |
| Plan, workload namespace | `apps/deployments`, `apps/statefulsets`, `apps/replicasets` | `get` the relevant controller. For a Deployment, also `list replicasets` |
| Plan, workload namespace | `core/pods`, `core/persistentvolumeclaims`, `core/serviceaccounts` | `get`. Read the ServiceAccount when pull credentials are inherited and none were set explicitly |
| Plan, workload namespace | `core/resourcequotas`, `core/limitranges` | `list` |
| Plan, with volumes | `core/persistentvolumes`, `storage.k8s.io/storageclasses` | Cluster-scoped `get` |
| Plan and execution, workload namespace | `core/pods`, `core/pods/eviction`, `core/pods/log` | Preflight checks `watch pods` and `create pods/eviction`. When a scan is needed, it also checks `get pods/log` and submits a dry-run request for `create pods` |
| Plan and execution, StatefulSet with volumes | `apps/statefulsets` | `patch` to check the reconciliation annotation during preflight and trigger controller reconciliation at cutover |
| Plan and execution, cluster | `authentication.k8s.io/selfsubjectreviews`, `authorization.k8s.io/selfsubjectaccessreviews` | `create` to confirm the executor's identity and permissions |
| Plan and execution, `default` namespace | `core/endpoints` | `get` the object named `kubernetes` and check admission on each API server individually |
| Plan and execution, impersonation | `kube-system/statefulset-controller` in `core/serviceaccounts` and `system:masters` in `core/groups` | `impersonate`. The probe identity must pass access reviews for creating Pods and PVCs. During execution, dry runs verify that admission policies block premature recreation |
| Plan and execution, cluster | `validatingadmissionpolicies` and `validatingadmissionpolicybindings` in `admissionregistration.k8s.io` | `get` and `create` (dry run) during planning. `get/list/create/delete` during execution, with a final check for leftover resources |
| Execution, cluster | `core/nodes` | `update` the source and target nodes to write task markers, add planned labels to the target, restore the source's prior scheduling state, and remove task markers |
| Execution, workload namespace | `core/pods` | `get/list/watch/create/delete` for image prewarming, helper Pods, and replacement instances. The tool stops writes on workload instances through the eviction subresource |

`verify` reads the `kube-system` namespace, the target node, the controller and its Pods, and the rebound PVCs and PVs. It also lists admission policies and bindings and checks for workload Pods still running on the source node. If `healthChecks` are configured, the runner also needs access to the corresponding HTTP or HTTPS endpoints.

## StorageClass

The `storage` path stops writes by pausing the entire selected controller, then restores it after cutover. It runs without modifying Nodes, creating admission policies, or using the eviction subresource.

| Phase and scope | API group and resource | Verbs and conditions |
| --- | --- | --- |
| Plan, cluster | `core/namespaces`, `core/persistentvolumes`, `storage.k8s.io/storageclasses` | `get` the workload namespace, `kube-system`, the source PVs, and the source and target StorageClasses |
| Plan, workload namespace | `apps/deployments`, `apps/daemonsets`, `apps/statefulsets` | `get` the selected controller and `list` all three controller types to check volume references. For a Deployment, also `list apps/replicasets` |
| Plan, workload namespace | `core/pods`, `core/persistentvolumeclaims`, `autoscaling/horizontalpodautoscalers` | `list` to check volumes, consumers, and autoscaling policies |
| Execution, cluster | `core/nodes` | `get` the nodes running volume consumers and the target node. For a DaemonSet, also `list` nodes to confirm that none match the label used to stop writes |
| Execution, workload namespace | Selected `apps` controller | `get/update`. If the StatefulSet volume template needs to change, also `delete/create statefulsets` to recreate the controller |
| Execution, workload namespace | `core/pods` | `get/list/watch/create/delete`. Also `patch` the watch marker Pod to confirm progress in observing that writes have stopped |

`storage verify` reads both namespaces, the source and target StorageClasses, the selected controller, the replacement PVCs, and the target PVs to check readiness and bindings.

## Shared Execution Permissions

| Scope | API group and resource | Verbs and conditions |
| --- | --- | --- |
| `kube-system` | `coordination.k8s.io/leases` | `get/create/update/delete` to acquire, renew, and release the `kube-migrate` migration lock |
| Cluster, with volumes | `core/persistentvolumes` | `get/update` to set the reclaim policy to `Retain` and rebind `claimRef`. Normal migration leaves PV deletion to the storage lifecycle |
| Workload namespace, with volumes | `core/persistentvolumeclaims` | `get/create/delete` to create and remove temporary PVCs and recreate workload PVCs under their original names. The StorageClass path also needs `list` |
| Workload namespace, with volumes | `core/services`, `core/secrets` | `get/list/create/delete` to check for resources left by the same copy operation and manage the ClusterIP Service and short-lived mTLS certificates |
| Workload namespace | `core/pods/log`, `core/serviceaccounts` | `get` to read scan results, copy progress, and, as needed, pull Secret references from the workload's ServiceAccount. Pod and Node migrations check log access during preflight when volume scanning is needed. The StorageClass path requires logs for the fast metadata manifest. Regular copies can proceed with reduced progress reporting |
| Automatic pull Secret creation | `authorization.k8s.io/selfsubjectaccessreviews`, `core/secrets` | `create` access reviews. Check `create secrets` in each workload namespace and check `get/delete secrets` for the exact `km-pull-<task-id>` name. Load credentials only after all checks pass |

Create the Secrets named in `helper.pullSecret` and `mover.pullSecret` in their corresponding namespaces ahead of time. The tool only references these Secrets. Specifying both skips automatic Secret creation. Cleanup verifies the UID and resource version of temporary Secrets. If the process was forcibly stopped and only startup or verification remains, resuming checks metadata only and prompts for manual review.

Use `resourceNames` to scope reads or deletes to specific names. Top-level resource creation remains outside that restriction. Cleanup lists copy resources by label selector, and the account's `list secrets` grant still applies across the namespace. [Kubernetes RBAC authorization](https://kubernetes.io/docs/reference/access-authn-authz/rbac/), [user impersonation](https://kubernetes.io/docs/reference/access-authn-authz/user-impersonation/), and [RBAC good practices](https://kubernetes.io/docs/concepts/security/rbac-good-practices/).

## Registry, Nodes, and Local Files

- **Image registry.** `images push` needs read and push access to the target project to check tags, upload layers and multi-architecture indexes, and read back digests. Nodes only need pull access. A temporary Secret inherits push access if the account used to create it can push. Create read-only Secrets in advance for node pulls. `registry.insecureSkipVerify` is off by default and applies only to HTTPS certificate verification for the push destination.
- **Nodes and containers.** Migrations run without SSH private keys, node runtime sockets, or `pods/exec`. Pod and StorageClass migrations access volumes through PVCs. The Node path can use `nodes.hostPath` to scan selected volume directories read-only if the admission policy allows the mount. Data still travels through PVCs. The mover uses UID 0. The source mover uses a read-only chroot, and the target mover must preserve numeric UIDs, GIDs, and file attributes. The mover runs without `privileged: true`. Policies that enforce non-root execution or disallow chroot may block copying.
- **Network.** Migration commands need access to the Kubernetes API, and the push command needs access to the target registry. Pod and Node admission probes also connect directly to each API server. During copying, the target Pod uses cluster DNS and the ClusterIP Service to reach the source on TCP 8730. For private image pulls, the node's container runtime must trust the registry certificate.
- **Local files.** The runner needs read access to the kubeconfig and selected registry credentials, and write access to the state directory, logs, and checkpoints. The state directory defaults to permissions `0700`. Use `0600` for configuration files containing plaintext passwords and keep them out of version control.
- **E2E tests only.** Full validation also creates and deletes the test namespace, test StatefulSets, and verification Pods, and reclaims test PVs after checking their UIDs. If no existing target StorageClass is specified, it also creates and deletes a test StorageClass. Grant these permissions separately for E2E runs.

## Pre-Deployment Checks

Run the following checks as the identity that will perform the migration. These commands cover commonly missed grants. Also run `plan` for your migration path and perform a trial migration in an isolated environment.

```bash
NS=app
kubectl auth can-i list secrets -n "$NS"
kubectl auth can-i create leases.coordination.k8s.io -n kube-system
kubectl auth can-i update persistentvolumes
kubectl auth can-i patch pods -n "$NS"                     # Storage
kubectl auth can-i create pods --subresource=eviction -n "$NS"  # Pod and Node
kubectl auth can-i create validatingadmissionpolicies.admissionregistration.k8s.io
kubectl auth can-i impersonate serviceaccounts/statefulset-controller -n kube-system
kubectl auth can-i impersonate groups/system:masters
```

The source files for checking these permissions are under `internal/` in the repository.

| Area | Source files |
| --- | --- |
| Instance preflight and execution | `nodemigrate/instance.go`, `nodemigrate/pod_exit.go` |
| Impersonation and admission | `kubeclient/engine.go`, `kubeclient/admission.go`, `nodemigrate/instance_guard.go` |
| StorageClass inventory, write suspension, and recovery | `storagemigrate/plan.go`, `storagemigrate/observe.go`, `storagemigrate/run.go` |
| Copying and pull credentials | `nodemigrate/native_copier.go`, `nodemigrate/registry_secret.go`, `toolassets/push.go` |
