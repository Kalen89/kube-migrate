# 业务 Pod 和 PVC 迁移

[English](workloads.md) | 简体中文

本工具的默认、唯一执行流程是迁移选定业务实例及其数据。源机器何时下线、如何替换节点、如何调整控制面或成员关系，由用户另行决定。

## 使用

不再需要 `--mode workloads` 和 `--source-policy keep-running`，也不提供 `agent` 或 `isolate` 入口。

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

命名空间支持白名单和黑名单。指定 `--namespace` 时只按白名单选择；未指定时按黑名单过滤，默认排除 `kube-system`，可通过 `--exclude-namespace` 追加。DaemonSet 和静态 Pod 不进入业务实例清单。源、目标均可带控制面角色标签，目标仍需可调度并满足业务的 nodeSelector、亲和性和污点容忍。

只迁移指定实例时使用 `pod plan -n infra --pod postgres-0 --target worker-new`。省略 `--source` 时从 Pod 反查源节点。也可在配置中设置 `namespaces: [infra]` 和 `pod: postgres-0`，命令行值优先。`node plan` 按命名空间盘点并拒绝单 Pod 选择。

指定实例必须存在于源节点且 Ready，由支持的控制器管理；指定 DaemonSet、静态 Pod 或不支持的实例会拒绝计划。选中 Pod 的全部 PVC 一起迁移，不单独拆卷；同命名空间中的其他实例不进入此次迁移清单，但共享 PVC、容量、其他副本健康与调度约束仍需检查。计划保存原 Pod UID，执行和续跑不会重新选择同名替换对象。文本计划与状态显示 `Selected Pod: namespace/name`，JSON 报告中的 `pod` 表示指定选择。

带 PVC 的 Deployment 仅支持单副本实例：所选 PVC 只能被该 Pod 引用，且 Pod 的 PVC 清单必须与控制器模板一致（防止迁移一块目标 Pod 不会挂载的卷），模板中也不得携带 hostPath/ephemeral 卷（替换 Pod 会原样挂载这些未检查的来源）；PVC 无 owner、归属原 Deployment 或其受支持的父资源时允许。替换 Pod 按原 ReplicaSet 模板创建并归属原 ReplicaSet，Deployment 的模板与副本数不发生改动。多副本共享 PVC 的 Deployment 不在支持范围。

Deployment 替换 Pod 使用 `<原 ReplicaSet 名>-<5 位后缀>`，例如 `web-6d89c94f5b-k7m2q`，保留业务名称和版本前缀，后缀使用与 Kubernetes 原生 Pod 相同的字母数字字符集。后缀按任务、ReplicaSet 和原 Pod 身份固定生成，创建前持久化；续跑沿用同名 Pod 并核对归属和 UID。计划和执行前检查同一命名空间内的目标名称是否重复，冲突时拒绝执行，需重新生成计划。完整名称最多 63 个字符，过长的 ReplicaSet 前缀会截短。即使源 Pod 是以前迁移生成的 `km-move-*`，新名称仍取原 ReplicaSet 前缀。StatefulSet 保持原 Pod 名称；临时准入保护资源仍使用工具专用名称。

## 执行顺序

1. 盘点源实例、控制器和 PVC，检查身份、权限、容量和准入。通过 Node 镜像列表和临时预热 Pod 准备镜像。两端需具备 mover，目标节点还需 helper 和业务镜像。即使关闭在线预同步，也会在停写前执行预热和扫描。
2. 对源节点临时 cordon，避免其他新 Pod 调度到源节点；以 Lease 和节点占用标记阻止冲突任务。
3. 为当前实例全部卷在线预复制，保持源实例运行，重新检查同组其他副本健康。
4. 添加仅针对当前实例的临时 CREATE 保护，分别验证 Pod 和每块 PVC 的服务端 dry-run 被本次规则拒绝。RBAC 拒绝不能冒充保护生效。
5. 驱逐前复核调度约束，通过按名称过滤的 LIST 获取当前资源版本，启动 Pod Watch 并记录起点。按 PDB 驱逐原 UID。只有收到相同 UID、同一源节点的删除事件，确认 Pod 处于终态、原业务容器有终止记录且源节点仍健康，才能继续。强删、节点失联或历史已过期导致无法确认时，保留保护并停在切换前。
6. 停写后执行最终同步（`fast` 档优先使用快速元数据守卫过滤同步并在前提不满足时自动回退全卷 `--checksum`，`strict` 档走全卷 `--checksum`；本轮统一追加 `--fsync`）、清理目标多余文件并按校验档位复核：strict 完整比较两侧内容摘要，fast 比对两侧结构摘要（不读文件内容）。同一实例全部 PVC 通过后才允许任何一块改绑。两种校验都在最终同步后并行读取源、目标两侧。
7. 原名称 PVC 全部绑定到目标 PV 后启动目标实例。带 PVC 的 StatefulSet 解除保护后由原控制器按原序号重建（若尚未创建，以临时顶层注解更新触发原控制器协调，至少间隔 15 秒补发一次）；无 PVC 的 StatefulSet（无 `volumeClaimTemplates` 且未在滚动更新）在保护生效期间按原序号和控制器模板直接定向创建到目标节点（保留 revision/身份标签及 hostname/subdomain，不迁移 `emptyDir` 等临时数据），就绪后解除保护；Deployment 替换 Pod 归属原 ReplicaSet。
8. 当前实例及同组副本 Ready 后再处理下一个，最终释放本次临时保护和占用标记，恢复源节点原调度状态。

工具不会删除 Node、添加驱逐其他 Pod 的 NoExecute 污点、停止 K3s／Agent／kubelet 服务或调整角色成员。控制器模板也不增加永久目标固定策略；后续无卷实例重建仍遵循原配置，迁移后的本地 PV 绑定目标节点。带 PVC 的 Deployment 同样不改模板：如果模板仍把 Pod 固定到源节点（nodeSelector/亲和性），迁移后控制器重建的 Pod 会因 PV 已绑定目标节点而无法调度，需要操作者在迁移后自行调整模板；模板未固定节点时，重建 Pod 会随卷的节点亲和落在目标节点。

文件系统预检只读取路径及分配信息，按目标已有副本估算剩余增长和串行 rsync 临时文件所需空间／inode。同一目标文件系统累加各卷增长量并取最大的单次临时峰值，不预支未来删除空间；稀疏文件按实际已分配块计算可复用量。它用于检查当前可用空间，不代替停写后的校验或保证后续业务写入空间。

节点容量按当前确认实例及串行阶段计算剩余峰值，包含 init 容器、restartable init sidecar 和 overhead；已在目标创建的本次替换 Pod 与辅助 Pod 按身份去重。namespace 配额使用实际辅助 Pod 与业务替换所需 requests／limits／Pod 数峰值及全部临时 PVC，不将节点 reserve 重复施加到每个 namespace。当前 LimitRange 的默认值和资源／存储范围也参与检查。

协调通知的注解键包含本次操作与实例标识，仅修改 StatefulSet 顶层 metadata，不修改 replicas 或 Pod 模板。Pod 创建后清理本次注解；中断续跑可恢复本次遗留注解，遇到其他客户端占用、UID 或 Spec 改变时停止。使用带 resourceVersion 的乐观锁，冲突后重新读取，保留其他注解。

创建、调度、容器运行和 Ready 各有独立日志及耗时，但共享一个 `waitTimeout` 总期限；strict 档的源摘要、最终同步及助手释放、目标摘要分别计时（fast 档为最终同步与结构校验）。阶段开始时原子刷新脱敏 `ActiveStage`，结束后追加 `Events` 并恢复上层阶段；命令运行期间即可查看 `.report.json`，无需等待退出。事务字段变化仍先同步持久化私有检查点并 fsync 文件和目录，再刷新报告和推进；仅阶段、事件或更新时间改变时只替换可重建报告，不重复写入完整私有状态，也不后台异步保存。`status` 显示最近私有事务检查点，实时观测以报告为准。进程异常退出时，报告可能保留上次的运行中阶段或丢失最近纯观测记录，应结合时间戳及日志判断。

## 失败续跑

```sh
./kube-migrate-linux-amd64 node status --state /opt/node-migration/business/state.json --json
./kube-migrate-linux-amd64 node resume --state /opt/node-migration/business/state.json --allow-downtime
```

原实例仍 Ready、尚未终止时，失败会尝试解除已知的本次保护。开始终止或停写后失败，保留当前保护和检查点，不处理下一实例。已经改绑的卷不会被回退；全部卷完成前不会启动实例。目标已可能写入后，不重新离线复制或自动回切旧数据。

检查点若已记录旧规则的替换 Pod 名称（`km-move-*` 或 12 位摘要后缀），新版本拒绝读取、执行或续跑，不提供名称兼容；如需查看旧任务，请使用原版本。已有 Pod 不会自动改名或重建。

启用在线预同步且原 Pod 仍同 UID、Ready、没有终止时间戳时，准备／停写检查点的续跑会刷新全部卷的在线预同步策略，然后重新执行停写前检查，避免使用过期的阈值结果。原 Pod 已开始终止或已经退出时，不回到在线预同步。

最终同步完成但校验不一致（strict 内容摘要或 fast 结构比对）时，工具保留失败记录并停止。排除原因后，对原检查点执行 `resume`：只有源实例仍已停写、原 PVC 绑定身份及同实例全部卷状态未改变、没有额外消费者，且尚未开始改绑或启动时，才重新执行最终同步并再次校验。任何卷已经进入切换或目标可能写入后，禁止用重同步覆盖目标数据。

清理复制助手前，工具会记录本轮 Pod、Service 和 Secret 的名称、类型与 UID。若删除中断，`resume` 可继续清理已确认属于本次操作的剩余资源，正常 resourceVersion 更新会重新核验后重试；同名资源被替换、出现未知对象或归属改变时仍停止，不扩大清理范围。请保留检查点和相关资源以便核验。使用旧复制后端创建的在途任务请用原版本完成。

新计划默认执行 1 轮在线预同步，每路 rsync 限速 256 MiB/s（`rsyncBandwidthLimit: 262144`），可通过 YAML 或 `plan --rsync-bandwidth-limit` 覆盖。显式 `0` 表示在线不限速。停写后的最终同步、重试及直接离线复制均不限速。目录扫描、checksum 和摘要校验仍会读取磁盘。目标 rsync 的默认内存请求为 256Mi，上限为 2Gi。

续跑时可用 `--rsync-bandwidth-limit 262144` 将后续新建的在线预同步设为每路 256 MiB/s，用 `--rsync-memory-limit 4Gi` 调整后续新建复制的目标 rsync 内存上限。省略参数时沿用检查点原值，同时传入的值会一起校验和保存。运行中的复制沿用启动时的参数，已成功的复制仍可接管。

旧机器下线是独立的用户操作，不是成功条件。迁移完成后的 `verify` 检查目标实例、控制器、目标 PVC/PV 和校验记录，不要求源机器仍在线，也不强制用户保留源节点对象或旧 PV。

节点和单 Pod 迁移仅接受 v14 检查点。缺少节点 hostname、卷身份或校验记录时停止执行。旧计划需要重新生成。

## 权限和验证边界

需要 v1 ValidatingAdmissionPolicy API、所选资源和临时保护的管理权限、StatefulSet metadata 的 patch 权限，以及独立身份 dry-run 所需 impersonation 权限。迁移前执行协调注解 patch 的服务端 dry-run，权限不满足时不会先停止源实例。CLI 探测使用控制器身份及 impersonated `system:masters` 组，仅做授权查询和 dry-run；不创建真实探测 Pod、不授予 RBAC 权限。

调度预检覆盖最新目标 Node 约束及显式 hostPort 冲突；必需 Pod 亲和／反亲和、硬 topology spread 会拒绝，并不模拟完整 scheduler。保护策略的独立身份 dry-run 用于确认保护规则生效，不保证未来业务 Pod 通过所有 webhook、带 scope 的配额或其他准入；最终结果仍由 Kubernetes API 和 scheduler 决定。

迁移通过 Kubernetes API 完成。业务命名空间需要允许 `watch pods` 和 `create pods/eviction`。扫描程序随 mover 镜像交付，通过 `get pods/log` 读取卷清单。并行清点和校验时，源、目标各需一个临时只读 Pod。

驱逐时，工具检查原 Pod 的 UID、节点和删除事件。Pod 必须进入 `Succeeded` 或 `Failed`，业务容器、常驻 sidecar 和临时容器必须有终止记录。若旧集群只返回 `Running` 和部分容器状态，即使原 Pod 已消失，工具也会暂停。请先在该版本的测试集群验证正常驱逐，避免在业务切换中遇到此限制。

`node` 通过 [配置文件](../examples/migration.yaml) 选择扫描目录。根目录为空时挂载 PVC。指定根目录时，路径校验通过后仅挂载其下对应的 local 或 hostPath PV 目录。配置不改变 StorageClass 的供给位置。若节点目录不同，使用 `nodes.overrides` 按 Node 名称单独配置。所选命名空间必须允许该只读 hostPath，且目录层级应由可信管理员控制。复制阶段双端始终使用 PVC。

Pod Ready 不能代替中间件复制、仲裁或业务请求可用性验证。可选 HTTP `healthChecks` 用于补充；源节点能下线与否，仍由用户按集群和现场环境评估。
