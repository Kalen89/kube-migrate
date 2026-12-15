# 工作负载 PVC 跨 StorageClass 迁移

[English](storage-class.md) | 简体中文

`storage` 命令组在同一 Kubernetes 集群内迁移一个 Deployment、DaemonSet 或 StatefulSet 的 PVC。配置用工作负载名称和目标 StorageClass 选择（待迁 PVC 属于单一源 StorageClass 时可省略 `--from` 自动推断，多源 StorageClass 时显式指定 `--from`）；计划与状态默认保存在独立的 `.kube-migrate/storage.json`。仅接受 v4 检查点。

首次执行及停写前的断点续跑都会在计划记录的消费者节点和目标卷绑定节点上运行 `protocol` 预检。该 Pod 不挂载业务卷。旧镜像、缺失的协议结果或消费者换节点都会阻止缩容。镜像问题修复后可用原检查点执行 `resume`。消费者换节点时请重新核对计划。没有运行中消费者的源卷优先复用已检查的绑定节点。有 PV 节点亲和性时，预检 Pod 按该约束调度，后续复制和校验固定在实际通过预检的节点。

```bash
kube-migrate storage plan -n app --workload sts/postgres \
  --to fast-storage --state .kube-migrate/postgres-storage.json

kube-migrate storage apply --allow-downtime \
  --state .kube-migrate/postgres-storage.json

kube-migrate storage status --state .kube-migrate/postgres-storage.json
kube-migrate storage verify --state .kube-migrate/postgres-storage.json
```

离线环境可给 `storage plan` 添加 `--config migration.yaml`。计划阶段校验仓库、镜像地址和拉取 Secret 引用。匿名仓库也可直接使用 `--registry registry.example.com/migration`。[推送交付包内的镜像](advanced-usage.zh-CN.md#内网仓库和拉取凭据)

执行或续跑需要自动创建拉取 Secret 时，会先通过 SSAR 检查目标命名空间的创建权限及该 Secret 的读取、删除权限，再读取仓库凭据。仅重建 StatefulSet、启动或验证时会跳过凭据读取。

`--workload` 也接受 `deployment/NAME` 和 `daemonset/NAME`，简写分别为 `deploy/NAME` 和 `ds/NAME`。计划只盘点指定工作负载和源 StorageClass（显式传入或自动推断），列出原 PVC、原 PV 以及需迁移的 StatefulSet 卷模板。

## 指定目标卷容量

省略 `--target-size` 时，每个新 PVC 沿用对应源 PVC 的容量请求。用 `storage plan --target-size 50Gi` 可将本次迁移的所有目标 PVC 统一为 `50Gi`。需要重建的 StatefulSet 卷模板也会使用指定容量。已记录的容量供 `apply` 和 `resume` 使用。

显式指定目标容量时，执行阶段会在工作负载仍在线时分别启动只读辅助 Pod 测量源卷和目标卷。两个 Pod 可调度到各自卷所在的节点。源卷取实际占用与文件逻辑大小中的较大值，同时按文件、目录等条目估算所需 inode 数。目标文件系统提供可用 inode 数时会同时比较字节数和 inode 数，否则记录提示并只比较字节数。容量不足或无法完成测量时会在停写前中止。

正在被业务 Pod 挂载的 `ReadWriteOncePod` 卷无法同时挂载测量。中断续跑时，工具会先清理本次迁移残留的测量 Pod。数据在停写前仍可能增长，停写后复制失败时，工具会保留源 PVC 和数据并中止改绑。目标 StorageClass 可按驱动规则向上取整实际供给容量。

## 在线预同步

`storage plan` 默认启用 `--precopy`。目标卷就绪后，工作负载继续运行，复制助手先将数据同步到目标卷。单节点挂载的源卷使用同节点助手。没有消费者节点的卷和仅允许单 Pod 写入的 `ReadWriteOncePod` 卷会跳过在线阶段。指定 `--precopy=false` 可直接进入停写流程。

`--precopy-rounds` 默认为 1，范围为 1～20。首轮期间改写量大时可指定 `--precopy-rounds 2`。`--precopy-threshold` 默认为 0，表示完成指定轮数后进入停写流程。设置正时长（最多 1 小时）时，某一成功轮次的 rsync 运行时间达到阈值以内即可停写。轮数用尽仍未达标时，工作负载保持运行，可用 `storage resume` 再试。在线阶段中断后续跑会刷新此前已就绪的卷。

## 执行顺序

1. 保持工作负载在线，校验复制镜像配置并复核源 PVC 清单，为每个源 PVC 申请新目标卷并检查绑定身份与节点拓扑。源、目标 StorageClass 可以由不同 provisioner 提供。
2. 完成计划中的在线预同步，确认能够监听目标命名空间的 Pod，再停止所选工作负载。Deployment 和 StatefulSet 缩容到零，DaemonSet 使用临时节点选择器停止全部 Pod。
3. 停写后，按检查点归档的 `--verification-mode`（默认 `auto`，总 PVC 请求 `<= 10 GiB` 选 `strict`，超过选 `fast`）执行最终同步：`strict` 档走全卷 `--checksum --fsync`；`fast` 档通过短暂只读 `kube-migrate-mover meta-scan` Pod（零 SSH）采集双端元数据，排除在线已静止文件后仅对变动文件执行 `--ignore-times --fsync --delete`（任一前提不满足自动回退全卷 `--checksum`）。随后通过两个只读 `mover verify` Pod 并行核对源、目标，`strict` 比对完整内容摘要，`fast` 比对目录结构摘要。结果缺失或不一致时禁止改绑，排除故障后用 `storage resume` 重试。全部卷通过校验并释放辅助 Pod 后，分别将源、目标 PV 设为 `Retain`，移除临时 PVC，并按原 PVC 名称预留目标 PV。重新确认预留并追平 Pod 监听检查点后，再替换原 PVC。
4. 如有 StatefulSet 卷模板改动，以原名称重建 StatefulSet，保留卷模板名与 Pod 序号。源类的保留 PVC 也会纳入迁移，修改过的卷模板在后续扩容时使用目标类。恢复工作负载并验证就绪及 PVC 绑定。

## 适用条件

- 源 PVC 已绑定且为可写的 Filesystem 卷。目标 StorageClass 支持动态供给，并能提供目标 PVC 请求的容量与访问模式。目标 PV 需要满足原消费者节点的挂载拓扑。
- 同一 PVC 在多个节点使用时需要 `ReadWriteMany`。其他工作负载占用的 PVC、带 HPA 的控制器，以及会随缩容或删除而清理 PVC 的 StatefulSet 会在计划阶段报错。重建卷模板时，StatefulSet 需要独立管理、没有额外 finalizer，并且所有现存 Pod 都已使用当前版本。分区滚更中保留旧版本的 StatefulSet 需要先完成滚更。
- 需要管理相应工作负载、PVC、PV、复制 Pod、Service、Secret 和迁移 Lease，并能监听目标命名空间的 Pod。读取 `pods/log` 权限用于实时进度及快速模式的元数据清单。辅助镜像须可拉取或已在节点缓存，可通过 `--helper-image` 和 `--mover-image` 指定。
- 所有调度节点必须能使用当前版本 `kube-migrate-mover:v0.4.0`。扫描 Pod 通过容器终止消息返回摘要。
- 在线预同步默认每路 rsync 限速 256 MiB/s（262144 KiB/s），可通过 `--rsync-bandwidth-limit` 指定 KiB/s，0 表示在线不限速。停写后的最终同步、重试及直接离线复制均不限速。可用 `--rsync-compress` 启用原生 rsync 压缩。

## 中断后继续

迁移因临时故障中断时，用同一状态文件续跑。工作负载一旦进入停写阶段，在全部卷完成切换前将保持停写。

```bash
kube-migrate storage resume --allow-downtime \
  --state .kube-migrate/postgres-storage.json
```

停写前发现新增或替换的源 PVC 时，需要重新生成计划。停写后发现这类变化或工作负载的 `generation` 改变时，迁移会停止。缺少停写 `generation` 的旧执行检查点也需要人工核对。处理前先确认各 PVC 当前绑定的 PV 和数据写入位置。

续跑时会从状态文件记录的 Pod `resourceVersion` 恢复监听，短暂出现后又退出的 Pod 也会被检查。发现可能写入源卷的 Pod 时，尚未开始改绑的受影响卷会重新同步。监听历史过期时，改绑前会重新同步此前已复制的卷。如果改绑中的 PVC 可能已经被写入，或有 PVC 开始改绑后监听历史缺失，工具会暂停并保留源 PV，等待人工核对。

旧 PV 与旧数据供人工恢复或后续清理。目标开始写入后，旧 PV 的数据停留在迁移时刻。通过 Helm 或 GitOps 管理 StatefulSet 时，需要将模板中的目标 StorageClass 和容量同步回声明来源。

## 待办

- [ ] 评估由业务写入方或存储后端提供的停写保障，覆盖 Pod 监听检查点之后到改绑完成之间仍可能出现的写入，以及绕过 Pod 直接访问存储的写入。
