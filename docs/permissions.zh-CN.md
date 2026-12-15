# kube-migrate 权限清单

[English](permissions.md) | 简体中文

权限由运行命令的 kubeconfig 身份、镜像仓库账号和辅助容器分别承担。下表按当前代码的 API 调用整理，供上线前审查。选择迁移路径后，再按工作负载类型、卷和认证方式核对所需权限。不要把全部权限合并到常驻业务账号。

## 先按命令确定范围

| 命令 | 访问范围 |
| --- | --- |
| `config print defaults`、三条路径的 `status` | 仅访问本地配置或检查点，无需连接集群和仓库 |
| `images push` | 读取本地交付程序及所选凭据，访问目标仓库，无需 kubeconfig 或 Docker 守护进程 |
| `pod plan`、`node plan` | 读取集群资源，执行身份审查、权限审查和服务端 dry-run。不会持久化业务变更，仍须具备相应写权限和身份模拟权限 |
| `storage plan` | 读取工作负载、同命名空间的卷使用情况和集群存储资源，无需身份模拟 |
| `apply`、`resume` | 按迁移阶段读写资源。首次执行和中途续跑建议使用同一专用身份，Pod 和 Node 会核对执行用户名 |
| `verify` | 读取集群并复核检查点，无需重新推送镜像或创建临时拉取 Secret |

**优先审核两项敏感权限。** Pod 和 Node 的准入探测使用 `system:masters` 组模拟。该组可绕过 RBAC 检查，应按集群管理员级别管控，避免给普通账号长期授权。仅迁移 StorageClass 时无需该权限。另一个敏感点是有卷复制时的 `list secrets`，它允许读取业务命名空间内的 Secret 内容。即使仓库支持匿名拉取，复制通道仍需临时 mTLS Secret。

## Pod 和 Node

两条路径共用实例迁移引擎。即使只指定一个 Pod，工具仍会跨命名空间盘点资源，执行时会临时禁止源节点调度。表中的 `core` 表示核心 API 组，RBAC 中写作 `""`。

| 阶段与作用域 | API 组和资源 | 动词及条件 |
| --- | --- | --- |
| 计划，集群 | `core` 的 `nodes`、`namespaces` | `get` 源节点、目标节点及 `kube-system` 命名空间 |
| 计划，所有命名空间 | `core/pods`、`apps/daemonsets`、`autoscaling/horizontalpodautoscalers` | `list`，检查容量、调度覆盖和自动扩缩容 |
| 计划，业务命名空间 | `apps/deployments`、`apps/statefulsets`、`apps/replicasets` | 按控制器类型 `get`，Deployment 还会 `list replicasets` |
| 计划，业务命名空间 | `core/pods`、`core/persistentvolumeclaims`、`core/serviceaccounts` | `get`。没有显式拉取凭据且需从 ServiceAccount 继承时读取对应账号 |
| 计划，业务命名空间 | `core/resourcequotas`、`core/limitranges` | `list` |
| 计划，有卷时 | `core/persistentvolumes`、`storage.k8s.io/storageclasses` | 集群范围 `get` |
| 计划及执行，业务命名空间 | `core/pods`、`core/pods/eviction`、`core/pods/log` | 预检 `watch pods` 和 `create pods/eviction`。需要扫描时还检查 `get pods/log` 并提交 `create pods` 的 dry-run |
| 计划及执行，带卷 StatefulSet | `apps/statefulsets` | `patch`，预检协调注解并在切换时触发控制器协调 |
| 计划及执行，集群 | `authentication.k8s.io/selfsubjectreviews`、`authorization.k8s.io/selfsubjectaccessreviews` | `create`，确认执行身份及权限 |
| 计划及执行，`default` | `core/endpoints` | `get` 名为 `kubernetes` 的对象，逐个检查 API Server 的准入结果 |
| 计划及执行，身份模拟 | `core/serviceaccounts` 中的 `kube-system/statefulset-controller`、`core/groups` 中的 `system:masters` | `impersonate`。探测身份须通过创建 Pod 和 PVC 的权限审查，执行期用 dry-run 验证准入策略能阻止提前重建 |
| 计划及执行，集群 | `admissionregistration.k8s.io` 的 `validatingadmissionpolicies` 和 `validatingadmissionpolicybindings` | 计划时 `get`、`create`（dry-run）。执行时 `get/list/create/delete`，完成时检查是否有残留 |
| 执行，集群 | `core/nodes` | `update` 源、目标节点，写入任务标记，按计划补目标标签，恢复源节点调度状态并移除标记 |
| 执行，业务命名空间 | `core/pods` | `get/list/watch/create/delete`，包括预热、辅助 Pod 和替换实例。业务实例停写使用驱逐接口 |

`verify` 读取 `kube-system`、目标节点、控制器及其 Pod、已改绑的 PVC 和 PV，列出准入策略及绑定，并检查源节点是否仍有业务 Pod。配置了 `healthChecks` 时，执行机还需要访问对应的 HTTP 或 HTTPS 端点。

## StorageClass

`storage` 不修改 Node，不创建准入策略，也不通过驱逐接口停写。它会暂停整个选定控制器，并在切换完成后恢复。

| 阶段与作用域 | API 组和资源 | 动词及条件 |
| --- | --- | --- |
| 计划，集群 | `core/namespaces`、`core/persistentvolumes`、`storage.k8s.io/storageclasses` | `get` 业务命名空间、`kube-system`、源 PV 及源和目标存储类 |
| 计划，业务命名空间 | `apps/deployments`、`apps/daemonsets`、`apps/statefulsets` | `get` 选中控制器，`list` 三类控制器检查卷引用。选择 Deployment 时另需 `list apps/replicasets` |
| 计划，业务命名空间 | `core/pods`、`core/persistentvolumeclaims`、`autoscaling/horizontalpodautoscalers` | `list`，核对卷、消费者及扩缩容策略 |
| 执行，集群 | `core/nodes` | `get` 卷消费者节点及目标节点。迁移 DaemonSet 时还要 `list`，确认停写标签未匹配任何节点 |
| 执行，业务命名空间 | 所选 `apps` 控制器 | `get/update`。若要改写 StatefulSet 的卷模板，还需 `delete/create statefulsets` 重建控制器 |
| 执行，业务命名空间 | `core/pods` | `get/list/watch/create/delete`，另需 `patch` 监听标记 Pod 以确认停写观察进度 |

`storage verify` 读取两个命名空间、源和目标存储类、所选控制器、替换后的 PVC 和目标 PV，检查就绪状态与绑定。

## 执行阶段的共用权限

| 作用域 | API 组和资源 | 动词及条件 |
| --- | --- | --- |
| `kube-system` | `coordination.k8s.io/leases` | `get/create/update/delete`，获取、续约和释放 `kube-migrate` 迁移锁 |
| 集群，有卷时 | `core/persistentvolumes` | `get/update`，设置 `Retain` 并改绑 `claimRef`。正常迁移不直接删除 PV |
| 业务命名空间，有卷时 | `core/persistentvolumeclaims` | `get/create/delete`，创建和回收临时 PVC，重建同名业务 PVC。Storage 还要 `list` |
| 业务命名空间，有卷时 | `core/services`、`core/secrets` | `get/list/create/delete`，检查同一次复制的残留对象，管理 ClusterIP Service 和短期 mTLS 证书 |
| 业务命名空间 | `core/pods/log`、`core/serviceaccounts` | `get`，用于扫描结果、复制进度和按需读取工作负载账号的拉取引用。Pod 和 Node 有卷扫描时会预检日志权限，Storage 的快速元数据清单需要读取日志，常规复制的进度日志可降级 |
| 自动创建拉取 Secret | `authorization.k8s.io/selfsubjectaccessreviews`、`core/secrets` | `create` 权限审查。按业务命名空间预检 `create secrets`，按 `km-pull-<任务 ID>` 精确预检 `get/delete secrets`，全部通过后再加载凭据 |

显式指定的 `helper.pullSecret` 和 `mover.pullSecret` 由现场预建在相应命名空间。工具只引用它们，不更新或删除它们。两个都已指定时跳过自动创建。临时 Secret 的清理按 UID 和资源版本校验。进程被强制中止后，若只剩启动或验证阶段，续跑只检查元数据并提示人工核对。

`resourceNames` 可以限制指定名称的读取或删除，不能约束顶层资源的 `create`。复制清理使用标签选择器列出对象，不能靠该选择器把账号的 `list secrets` 权限限制到任务内。参见 [Kubernetes RBAC 授权](https://kubernetes.io/docs/reference/access-authn-authz/rbac/)、[身份模拟](https://kubernetes.io/docs/reference/access-authn-authz/user-impersonation/) 和 [RBAC 安全实践](https://kubernetes.io/docs/concepts/security/rbac-good-practices/)。

## 仓库、节点与本地文件

- **镜像仓库**。`images push` 需要目标项目的读取和推送权限，包括检查标签、上传层与多架构索引、回读摘要。节点只需拉取权限。若自动下发的账号有推送权，临时 Secret 也具备该权限。建议为节点预建只读 Secret。`registry.insecureSkipVerify` 默认关闭，只影响推送目标的 HTTPS 证书校验。
- **节点和容器**。迁移不使用 SSH 私钥、节点运行时 socket 或 `pods/exec`。Pod 和 Storage 通过 PVC 访问卷。Node 可选用 `nodes.hostPath` 只读扫描选中的卷目录，需准入策略允许对应挂载。实际复制仍通过 PVC。mover 使用 UID 0，源端使用只读 chroot，目标端需保留数字 UID、GID 和文件属性。没有要求 `privileged: true`，强制非 root 或禁止 chroot 的策略可能阻断复制。
- **网络**。迁移命令需要访问 Kubernetes API，推送命令需要访问目标仓库。Pod 和 Node 的准入探测还要直连各 API Server。复制时目标 Pod 通过集群 DNS 和 ClusterIP 连接源端 TCP 8730。节点拉取私有镜像时仍需由容器运行时信任仓库证书。
- **本地文件**。执行机要能读取 kubeconfig 和所选仓库凭据，能写入状态目录、日志和检查点。状态目录默认权限为 `0700`，含明文密码的配置建议设为 `0600`，禁止提交到版本库。
- **仅 E2E 测试**。完整验收还会创建和删除测试命名空间、测试 StatefulSet、校验 Pod，并按 UID 校验后回收测试 PV。没有指定现成目标存储类时还要创建和删除测试 StorageClass。这些权限不应作为常规迁移的默认授权。

## 交付前核对

使用实际执行身份检查权限。以下命令只核对几个容易遗漏的授权项，不能替代对应路径的 `plan` 和隔离试迁移。

```bash
NS=app
kubectl auth can-i list secrets -n "$NS"
kubectl auth can-i create leases.coordination.k8s.io -n kube-system
kubectl auth can-i update persistentvolumes
kubectl auth can-i patch pods -n "$NS"                     # Storage
kubectl auth can-i create pods --subresource=eviction -n "$NS"  # Pod 和 Node
kubectl auth can-i create validatingadmissionpolicies.admissionregistration.k8s.io
kubectl auth can-i impersonate serviceaccounts/statefulset-controller -n kube-system
kubectl auth can-i impersonate groups/system:masters
```

代码核对入口位于源码仓库的 `internal/` 目录。

| 功能 | 源文件 |
| --- | --- |
| 实例预检和执行 | `nodemigrate/instance.go`、`nodemigrate/pod_exit.go` |
| 身份模拟和准入 | `kubeclient/engine.go`、`kubeclient/admission.go`、`nodemigrate/instance_guard.go` |
| 存储类盘点、停写和恢复 | `storagemigrate/plan.go`、`storagemigrate/observe.go`、`storagemigrate/run.go` |
| 复制和拉取凭据 | `nodemigrate/native_copier.go`、`nodemigrate/registry_secret.go`、`toolassets/push.go` |
