# 变更记录

[English](CHANGELOG.md) | 简体中文

## 未发布

- 所有迁移通过 Kubernetes API 和集群内 mTLS 完成，移除 SSH 登录、私钥、端口、主机指纹配置及节点运行时连接。离线环境需提前分发镜像。
- Node 迁移支持 `nodes.hostPath` 统一根目录和 `nodes.overrides.<节点名>.hostPath` 单节点覆盖。扫描时仅挂载选中卷的只读目录。留空和单 Pod 迁移均挂载 PVC。
- Node 和 Pod 迁移通过 Pod Watch 和驱逐确认停写，新增 `watch pods`、`create pods/eviction` 预检。有卷扫描时还检查 `get pods/log`。
- 预同步配置统一放在 `precopy` 下，包含 `enabled`、`rounds`、`threshold`、`minBytes` 和 `minFiles`。旧的平铺写法不再支持。
- `node`、`pod`、`storage` 默认在线预同步 1 轮，每路 256 MiB/s。写入频繁时可设 `--precopy-rounds 2`，停写后不限速。
- 只接受节点及单 Pod 任务 v14、存储任务 v4 和 mover v0.4.0 的协议。移除旧入口、配置别名与检查点转换。用 `pod plan` 选择单个实例，用 `config print defaults` 获取配置。
- 两端在最终同步后并行校验。完整内容或结构摘要缺失、不匹配时，禁止改绑。报告刷新失败会告警，私有检查点写入失败仍中止操作。
- 卷复制统一使用内置的 mTLS mover。移除旧版 pv-migrate 命令、镜像配置和离线归档。使用旧后端创建的在途任务请用原版本完成。
- mover v0.4.0 内置扫描和挂载检查。实际运行的镜像须返回协议 4 和 mTLS 标识。协议不符时在停写前中止。
- 只读扫描允许准入控制器挂载只读时区 ConfigMap。创建超时后按任务、命令和挂载核对身份，再按 UID 清理。
- 新增 `images push`，将内嵌的双架构 BusyBox 和 mover 推送至 HTTPS 仓库。推送前检查两个目标标签，跳过相同摘要，上传后回读校验。
- `registry.auth` 支持 `dockerConfig: true` 或 `username` 加 `password`，匿名仓库可省略。计划阶段校验仓库与镜像绑定。helper 和 mover 可分别引用已有拉取 Secret，执行中需要临时 Secret 时先按命名空间和名称预检权限，再读取凭据。

### 升级清单

1. 先用原来的程序和镜像完成所有在途任务，保留原检查点。新版本不会查找旧版默认状态目录，也不会转换旧检查点。
2. 检查定时任务、流水线和运维脚本。用 `pod plan --pod` 代替 `node plan --pod`。使用 `pod`、`node` 或 `storage` 下的子命令，移除旧的顶层调用和 pv-migrate 参数。
3. 运行 `kube-migrate config print defaults` 生成新配置，按需填写 `precopy` 和 `nodes`。删除平铺的预同步字段、SSH 配置、`filesystemHelper` 和 `--filesystem-helper`。
4. 给相关节点分发同一版 mover 并更新自定义镜像地址。在业务命名空间确认具备读取 Pod 日志的权限，再重新执行 `plan` 并核对迁移范围。仅用于本工具的 `pods/exec` 授权可以移除。

## 0.1.0

- 支持 Linux x86_64 / ARM64 单文件交付，内嵌固定版本 pv-migrate、双架构文件系统助手及三个默认辅助镜像。停写前自动导入节点缺少的默认辅助镜像，已有可用镜像直接复用。保留外部工具路径和自定义镜像配置。
- 统一迁移日志：交互终端展示当前进度，重定向自动降级追加文本，提供 `--progress` 和 `--verbose`；详细日志保留底层工具及阶段记录。
- 结果清单按实例和 PVC 分组，用就绪/完成语义展示终态；失败集中显示原因、最近观察状态和续跑入口，保持检查点与 JSON 输出兼容。
- 提供 `plan`、`apply`、`resume`、`status`、`verify` 子命令；常规流程使用 `plan`、`apply`，执行结束自动验证。
- 提供 `config print defaults`，输出与 `plan` 一致的静态默认 YAML，可重定向保存后修改使用。
- 支持命名空间白名单和黑名单：有白名单时优先使用白名单，没有白名单时按黑名单筛选，默认排除 `kube-system`。
- 支持 `plan --namespace <namespace> --pod <name>` 及 YAML `pod`，整体迁移指定实例与全部 PVC；省略时保持原范围行为，指定实例无效或显式空值时拒绝计划，续跑固定原实例身份。
- 自动识别集群凭据和发布包依赖，默认创建私有任务目录，SSH 复用标准 known_hosts。
- 根目录 `main.go` 提供入口，`cmd/` 定义子命令，文件系统助手独立置于 `tools/`。
- 支持无 PVC 的 Deployment，以及多副本、单实例多 PVC 的 StatefulSet，保留原控制器和其他副本。
- Deployment 替换 Pod 保留原 ReplicaSet 名称前缀，使用与原生 Pod 对齐的 5 位固定后缀并限制总长度，计划与执行前拒绝目标名称碰撞；不兼容旧替换名称检查点，StatefulSet 名称与临时保护资源不变。
- 支持在线预同步、成功轮数或显式同步耗时条件、每路 rsync 带宽限制。
- 新计划每路 rsync 默认限速 50 MiB/s（51200 KiB/s），YAML 或命令行可覆盖，显式 `0` 表示不限速；已存档任务保留原配置。
- 支持 `resume --rsync-bandwidth-limit` 原子保存后续复制限速，保留检查点原进度与现有 Job；省略沿用原值，显式 `0` 表示不限速。
- 停写后执行最终 checksum 同步和完整摘要校验，全部卷通过校验后再切换原名称 PVC，保留旧 PV 和数据。
- 使用 PDB Eviction、CREATE 准入保护、源容器退出确认、UID 校验及持久化检查点控制切换与恢复。
- 保护解除后通知 StatefulSet 重新协调，清理本次临时注解，保持原 Spec、Pod 模板和副本数。
- 分别输出复制校验、Pod 创建、调度、容器启动和 Ready 的进度及耗时，随检查点刷新脱敏报告。
- 提供镜像预热、容量和文件系统预检、可选 HTTP 健康检查及离线发布包。
- 辅助服务使用 `helper`、`sshd`、`rsync` 分组，每组配置 `image` 和 `resources`，兼容旧镜像配置。
- 迁移容量预留统一使用 `reserve.cpu`、`reserve.memory`、`reserve.pods`，兼容原顶层字段。
- 自定义 CPU、内存 requests／limits 同时用于实际辅助 Pod、容量及命名空间配额预检，保存到检查点供续跑使用。
- 迁移完成后恢复源节点原调度状态，节点下线及控制面成员调整由用户决定。
- `--version` 同时显示源提交、UTC 构建时间和当前检查点格式；新检查点使用格式 9，保存并校验 Pod 选择，兼容读取格式 6、7、8 的业务迁移任务。
- 离线打包复用运行时的固定依赖摘要，校验两架构归档和可执行条目、主程序构建信息、发布包文件清单及内容，生成 `.sha256` 校验文件。
- 源码运行说明改为 `make build` 后调用 `bin/` 主程序，明确 `go run` 需要显式指定助手与复制工具。
- 测试案例使用迁移前一次写入的唯一 token 和 SHA-256 验收；容器启动不重建验证数据，明确 xattr、硬链接和特殊文件的支持边界。
- 最终摘要不一致可通过原检查点续跑，在确认仍停写、原绑定及无消费者且未开始切换后，重新扫描并同步；禁止覆盖已经切换或启动的目标。
- 复制资源清理前持久化 UID 和归属，中断后可继续清理已确认的本次对象，拒绝同名替换及未知资源；控制器正常更新引起版本冲突时重新核验、保存版本并有限重试。
- 准备或停写阶段续跑时，启用预同步且仍在线的原实例重新执行预同步；驱逐前再次检查目标节点约束和 hostPort 冲突，关闭预同步时允许原实例正常占用源卷。
- 镜像按实际运行节点预热：源端准备 sshd，目标准备业务、helper 和 rsync；源端已 cordon 或关闭预同步时仍先准备复制镜像。
- 提供 `parallelDigest`／`--parallel-digest`，默认 false；显式开启后在最终 checksum 同步完成后并发读取两侧完整摘要，不降低校验要求。
- 合并纯阶段、事件及更新时间变化引起的私有全量写盘，仅原子刷新可重建报告；所有事务变化仍先 fsync 私有检查点及目录，成功后才更新报告。
- 续跑磁盘预检按目标已有分配计算剩余增长及串行 rsync 临时峰值，避免重复要求整份空闲空间；不预支未来删除空间或稀疏文件的未分配空间。
- 节点容量按当前迁移阶段及实际 Pod 身份计算，纳入 init／sidecar／overhead；命名空间配额按实际辅助 Pod 峰值及临时 PVC 检查，独立于节点 reserve，并纳入 LimitRange 默认值及范围。
- 计划、执行及驱逐前刷新目标节点约束和显式 hostPort 冲突检查，拒绝必需 Pod 亲和／反亲和及硬 topology spread；明确最终 API 准入和 scheduler 边界。

- 高可用准入保护在每次预检和停写前重新发现 API Server，逐入口确认策略实际生效，避免仅验证一个入口时控制器抢先补建副本。
