# 迁移日志与结果清单

[English](logging.md) | 简体中文

运行中的终端显示当前实例、阶段和等待状态。实例完成、警告及失败保留为历史记录；成功结束后输出实例与 PVC 清单。每个实例只有一个主项，卷列在该实例下。

## 选择显示方式

```bash
# 自动识别当前进度输出终端；默认行为
./kube-migrate-linux-amd64 node apply --allow-downtime --progress auto

# 追加文本，适合保存、回看或贴入故障记录
./kube-migrate-linux-amd64 node resume --allow-downtime --progress plain

# 同时查看内部步骤和带来源标识的底层工具输出
./kube-migrate-linux-amd64 node resume --allow-downtime --verbose

# 合并重定向时自动使用普通文本
./kube-migrate-linux-amd64 node apply --allow-downtime 2>&1 | tee migration-console.txt
```

`--progress auto|plain|tty` 与 `--verbose` 只影响本次命令显示，不保存到迁移检查点。动态显示依据实际接收进度的 stderr 判断；非交互输出、无法取得可用终端尺寸或不适合原位刷新的终端使用普通文本。`NO_COLOR` 关闭颜色，文字级别仍保留。

进度和诊断写入 stderr。`--json` 的 stdout 保持单个脱敏 JSON 对象，字段和内部阶段值不因人读显示变化而改变。`config print defaults` 保持纯配置输出。

## 如何理解进度

- `INFO` 记录有意义的阶段变化和完成事实，`WAIT` 表示仍在等待，`WARN` 表示需要留意的情况，`ERROR` 记录错误。底层工具可能输出随后恢复的错误，本次命令是否失败以最终操作结果和退出码为准。
- 实例数量以计划中的具体 Pod 实例为单位。同一实例的多个 PVC 不重复计为多个实例；完成数量不代表耗时百分比。
- 预同步本轮成功只表示本轮复制及清理完成。源仍在线时不能宣称最终一致；进入切换前还要确认源进程退出、完成最终同步并校验所有卷。
- 读取到目标端 mover 的进度日志时，终端显示本轮复制的字节数、速度和百分比。没有进度日志时，无法据此判断传输是否停滞。
- 在线预同步显示每路 rsync 的带宽上限，新计划默认 262144 KiB/s（256 MiB/s）。`resume` 修改的上限只用于之后新建的在线复制，停写复制不限速。
- rsync 容器运行时间包含连接、扫描和传输。命令等待时间、单阶段时间与整个任务跨次执行的时间分别计算，不能把人工暂停算作复制助手清理开销。
- `fast` 表示快速元数据守卫过滤同步（不满足前提时自动回退全卷 `--checksum`）加结构元数据比对；`strict` 表示独立读取并比较源、目标完整内容摘要。健康检查会说明是否配置额外 HTTP 探测，Pod Ready 不代表已经覆盖 HTTP 业务探活。

## 失败与恢复

失败输出集中列出错误原因、相关实例与阶段、日志及报告位置。复制阶段失败时，若已收到进度日志，工具会显示最近一次进度及观察时间。本地等待结束后，远程复制 Pod 可能仍在运行。

```bash
./kube-migrate-linux-amd64 node resume \
  --state /opt/node-migration/task-006/state.json --allow-downtime
```

处理错误后继续使用原状态文件。工具不根据终端日志推进迁移，也不因显示失败自动回滚已经切换的卷。独立清理错误保留在错误信息中，失败仍返回非零退出码。

## 详细日志与只读状态

原有 `<state>.log` 保留内部步骤、底层工具原文及 `action=`、`stage=` 等排障信息。文件使用追加记录，不写入终端颜色和原位刷新控制字符。终端显示使用操作者本地时间并注明时区，详细记录保留完整时间信息。

日志行增加了级别和来源前缀，依赖旧整行正则的脚本需要调整；`action=`、`stage=` 等检索关键词仍保留。脚本读取任务结果应使用 `status --json`，它保持既有单对象格式，终端文字和详细日志都不是 JSON 事件流。

```bash
./kube-migrate-linux-amd64 node status --state /opt/node-migration/task-006/state.json
./kube-migrate-linux-amd64 node status --state /opt/node-migration/task-006/state.json --json
```

`status` 只读取本地私有检查点，显示更新时间。它不访问 Kubernetes，也不证明现在仍有迁移进程运行或实例仍健康。`started` 在人读清单中显示为“目标已就绪”，`validated` 显示为“整批迁移验证通过”；JSON 与检查点中的原阶段值保留。

## 脱敏进度报告（`state.json.report.json`）

`pod` 与 `node` 迁移执行期间会在检查点同目录自动生成 `<--state 路径>.report.json`（默认 `.kube-migrate/state.json.report.json`），结构与 `status --json` 一致。该文件不是手工配置文件，不可用于续跑。

### 与 `state.json` 的区别

| 维度 | `state.json`（私有检查点） | `state.json.report.json`（观测报告） |
| --- | --- | --- |
| 用途 | 权威事务状态，供 `apply`、`resume`、`status` 使用 | 纯只读观测摘要，供人工、脚本或监控读取 |
| 是否脱敏 | 否（含完整 Pod 模板、环境变量、kubeconfig 路径） | 是（已剔除 `Options`、Pod 模板、Secret/Env 等敏感信息） |
| 写入策略 | 事务字段变化时同步落盘并 `fsync` 文件与目录 | 通过临时文件原子 `rename` 替换，不做 `fsync`；仅阶段、耗时或更新时间变化时只刷新报告 |
| 适用命令 | `pod` / `node`（`storage` 使用 `storage.json`） | 仅 `pod` / `node` 生成（`storage` 暂不生成 `.report.json`） |

> 脱敏报告刷新失败仅告警，私有检查点写入失败会阻止后续操作。报告可能滞后，`status` 只读取私有检查点。

### 顶层字段

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `ID` | string | 迁移任务 ID（16 位十六进制，与辅助资源标签关联） |
| `Source` / `Target` | string | 源节点名与目标节点名 |
| `Phase` | string | 整体阶段（`planned` / `validated`） |
| `UpdatedAt` | RFC3339 | 报告最后刷新时间（UTC） |
| `ActiveStage` | object / null | 当前正在执行的阶段；空闲或结束后为 `null` |
| `Events` | array | 已结束阶段的耗时时间线（`StageEvent` 列表） |
| `Workloads` | array | 每个实例的状态、停写/就绪时间戳及所属 PVC 详情 |
| `Capacity` | object | 目标节点资源预检结果（`Required` / `Allocatable` 等） |
| `Namespaces` / `pod` | array / string | 迁移命名空间范围；单 Pod 迁移时包含 `pod` |
| `RsyncBandwidthLimit` | int64 | 在线预同步限速（KiB/s，`0` 为不限速） |
| `Precopy` / `PrecopyRounds` / `PrecopyThreshold` | bool / int / int64 | 在线预同步开关、轮数预算、收敛阈值（纳秒） |
| `VerificationMode` | string | 计划期归档的校验档位（`fast` 或 `strict`） |
| `targetLabelPatches` / `TargetLabelsApplied` | map / bool | 需补齐的目标节点标签及是否已执行 |
| `SourceRestored` | bool | 源节点调度策略是否已恢复原值 |

### 阶段记录与实例卷字段

- **`ActiveStage` 与 `Events[]`**：包含 `stage`（阶段名）、`resource`（对象标识）、`startedAt`、`finishedAt`、`status`（`running` / `succeeded` / `failed`）、`elapsedMillis`（毫秒耗时）。常见 `stage`：`image-prewarm`、`prepare-volume`、`disk-preflight`、`online-precopy`、`stop-writes`、`manifest-diff`、`final-sync`、`verify-tree`、`parallel-digests`、`switch-pvc`、`start-workload`、`wait-pod-ready`、`validate-workloads`、`health-before`、`health-after`。
- **`Workloads[]`**：记录 `Kind`、`Namespace`、`Name`、`instance`（Pod 名）、`Phase`、`EvictedAt`、`StoppedAt`、`ReadyAt`（停机窗口为 `ReadyAt - StoppedAt`）及 `volumes` 列表。
- **`Workloads[].volumes[]`**：
  - `PVC` / `Phase`：PVC 名称与卷阶段（`planned` → `prepared` → `precopy-ready` → `stopped` → `verified` → `switched` → `started`）。
  - `Source` / `Target` / `Match`：`strict` 档（或已完全对齐的卷）的双端内容摘要及一致结果。
  - `TreeSource` / `TreeTarget` / `TreeMatch`：`fast` 档双端结构元数据摘要及一致结果。
  - `precopy` 记录 `ready` 与各轮 `rounds[]`，包括 `startedAt`、`finishedAt`、`elapsedMillis` 和 `syncMillis`。

### 常用 `jq` 查询示例

```bash
# 查看当前正在执行的阶段与更新时间
jq '{phase: .Phase, updatedAt: .UpdatedAt, active: .ActiveStage}' \
  .kube-migrate/state.json.report.json

# 导出停写切换关键阶段耗时（毫秒）
jq -r '.Events[] | select(.status == "succeeded")
  | select(.stage | IN("stop-writes","manifest-diff","final-sync","verify-tree","parallel-digests","switch-pvc","start-workload","wait-pod-ready"))
  | [.resource, .stage, .elapsedMillis] | @tsv' \
  .kube-migrate/state.json.report.json

# 查看各 PVC 的在线预同步轮次与校验结果
jq '.Workloads[] | {instance, stoppedAt: .StoppedAt, readyAt: .ReadyAt, volumes: [.volumes[] | {pvc: .PVC, phase: .Phase, match: .Match, treeMatch: .TreeMatch, rounds: .precopy.rounds}]}' \
  .kube-migrate/state.json.report.json
```
