# 架构总览（3–5 分钟快速读懂）

[English](architecture.md) | 简体中文

本文档面向新加入开发的工程师，用简洁的大框架说明 `kube-migrate` 的技术选型、模块分层，以及 **`Pod → Pod`**、**`Node → Node`**、**`SC → SC`** 三条迁移路径如何协同工作。关于每个设计背后的“为什么”、安全证明与实测数据，请参阅 [技术实现细节与设计总结](design-details.zh-CN.md)。

## 一、一句话定位与核心技术栈

`kube-migrate` 是一个**无常驻 Operator、单二进制交付、事务检查点驱动**的 Kubernetes / K3s 同集群迁移编排引擎。

| 层次 | 选用的技术 | 承担职责 |
| --- | --- | --- |
| CLI 与配置 | Go 1.26 + Cobra + `sigs.k8s.io/yaml` | `pod` / `node` / `storage` / `config` / `images` 子命令、源节点与源 StorageClass 自动推断、参数优先级合并、动态终端与 JSONL 日志 |
| Kubernetes 编排 | `client-go` + `controller-runtime` | 资源盘点、Lease 排他锁、PDB Eviction、PVC/PV 改绑、Workload 恢复 |
| 切换期防并发写入 | `ValidatingAdmissionPolicy`（v1）+ `default/kubernetes` 逐端点探测 | 停写前验证所有 API Server 入口均已生效拦截，防止控制器抢先重建 Pod 挂载半迁移卷 |
| 跨节点数据通道 | 自研 `kube-migrate-mover`（mTLS 1.3 + 一次性 Ed25519 CA/证书 + chroot 只读 rsync 3.5.2，TCP 8730） | 零 OpenSSH 依赖的双向加密差分传输、在线/离线过滤排除、结构化进度回执 |
| 卷扫描 | 只读 Pod 直接运行 `kube-migrate-mover` | 空间清点、挂载边界检查、元数据清单和并行校验 |
| 事务持久化 | 原子落盘检查点（`state.json` / `storage.json`）+ `0600` 旁路元数据文件（`*.fast-meta.*.gz`） | 任意阶段中断均可幂等续跑（`resume`），绝不覆盖已写入数据的目标卷 |

## 二、全局系统分层

```mermaid
flowchart TB
    CLI["CLI 入口 (cmd/: pod / node / storage / config / images)"]
    subgraph Orchestration["事务编排层"]
        NM["node 引擎 (internal/nodemigrate)"]
        SM["storage 引擎 (internal/storagemigrate)"]
        CP["检查点与旁路持久化 (state.json + .fast-meta.gz)"]
    end
    subgraph Core["公共核心能力"]
        FS["文件系统扫描与元数据守卫 (internal/filesystem)"]
        NC["原生 mTLS 复制编排 (nativeCopier)"]
        PROTO["Mover 协议与标签能力 (internal/moverproto)"]
    end
    subgraph Runtime["执行载体与集群基础设施"]
        K8S["Kubernetes API (Lease / VAP / Pod / PVC / PV)"]
        MOVER["集群内 mover Pod (mTLS 8730 + rsync 3.5.2 + meta-scan)"]
        HOST["只读扫描 Pod (PVC 或仅 node 可选的 hostPath)"]
    end

    CLI --> NM
    CLI --> SM
    SM -.复用 RunPrecopyRounds 与 nativeCopier.-> NM
    NM --> CP
    SM --> CP
    NM --> NC
    NM --> FS
    SM --> FS
    NC --> PROTO
    NM --> K8S
    SM --> K8S
    NC --> MOVER
    SM -.零 SSH meta-scan Pod.-> MOVER
    NM --> HOST
    HOST -.复用算法.-> FS
    MOVER -.复用算法.-> FS
```

**核心设计原则**：

- 三条迁移路径使用同一个 mover 镜像，通过 `internal/filesystem` 计算清单、摘要和排除列表。
- **按需短生命周期资源**：辅助 Pod、一次性 mTLS 证书、Service、准入策略全部绑定本次操作 ID，每轮结束即清理，不向目标集群引入常驻 Controller。

## 三、三条迁移路径大框架

### 1. `Pod → Pod` 单实例精确搬迁

定位一个命名空间下的单个业务实例（StatefulSet 某序号 Pod 或单副本独占 PVC 的 Deployment Pod），省略 `--source` 时自动从 Pod 所在节点推断，仅将其与自身全部 PVC 从源节点搬到目标节点，同节点其余业务完全不受影响。

```mermaid
flowchart LR
    P1["定位单实例 (Pod UID + 控制器 + 全部 PVC)"] --> P2["目标节点准备临时 PVC/PV 与预热镜像"]
    P2 --> P3["在线预同步 (mTLS 8730, 源 Pod 在线)"]
    P3 --> P4["加 VAP 保护并驱逐源 Pod (Pod Watch 确认退出)"]
    P4 --> P5["停写判差 + 最终同步 + 校验 (fast/strict)"]
    P5 --> P6["原名 PVC 改绑目标 PV (旧 PV 保持 Retain)"]
    P6 --> P7["解除保护, 在目标节点恢复原实例 Ready"]
```

- **身份保留**：StatefulSet 保持原 Pod 名与序号；Deployment 在目标节点由原 ReplicaSet 接管替换 Pod；Service 与控制器 UID 均保持不变。
- **多卷原子门禁**：同一实例挂多块 PVC 时，必须全部 PVC 校验通过后才开始改绑，全部改绑完成后才启动实例。

### 2. `Node → Node`（整节点 / 命名空间批量搬迁：`node plan`）

复用与 `Pod → Pod` 完全相同的单实例状态机，在计划期按命名空间白名单/黑名单盘点源节点上所有支持的实例，按实例**串行**迁移：

```mermaid
flowchart TB
    N1["盘点源节点范围内实例 + 整批节点容量与配额预检"] --> N2["预热源/目标缺失的默认辅助镜像与业务镜像"]
    N2 --> N3["临时 cordon 源节点 (迁移后恢复原调度状态)"]
    N3 --> N4["逐实例串行执行: Pod -> Pod 全流程"]
    N4 --> N5{"仍有待迁实例?"}
    N5 -- 是 --> N4
    N5 -- 否 --> N6["恢复源节点原调度策略 + 整批健康检查"]
```

- 整批共用一次 Lease 排他锁，每完成一个实例立即同步事务检查点并刷新脱敏报告；任意实例失败均保持现场，修复后用原检查点 `resume` 从断点继续。

### 3. `SC → SC`（同集群跨 StorageClass 迁移：`storage plan`）

面向同一集群内的单个 Deployment、DaemonSet 或 StatefulSet，将其待迁 PVC 迁往目标 StorageClass（`--to`；单一源 StorageClass 时可省略 `--from` 自动推断），可选调整容量（`--target-size`）。**全程纯 Kubernetes API，零 SSH 依赖**。

```mermaid
flowchart LR
    S1["按目标 SC 动态供给全部临时 PVC (可选容量测量)"] --> S2["在线预同步 (单节点 RWO 同节点调度源 mover; RWOP 跳过)"]
    S2 --> S3["停止工作负载 (Deploy/STS 缩容到 0; DS 临时调整调度条件)"]
    S3 --> S4["Pod Watch + 挂载归零确认"]
    S4 --> S5["最终同步 (fast: meta-scan Pod 判差过滤; strict: 全卷 checksum)"]
    S5 --> S6["原名 PVC 改绑目标 PV + 必要时重建 STS 卷模板"]
    S6 --> S7["恢复副本数与调度条件, 等待全量 Ready"]
```

### 三条路径核心差异速查

| 对比维度 | `Pod → Pod` | `Node → Node` | `SC → SC` |
| --- | --- | --- | --- |
| 触发入口 | `pod plan -n <ns> --pod <pod> --target <node>` | `node plan` | `storage plan -n <ns> --workload <kind/name> --to <sc2>`（多源 SC 时指定 `--from`） |
| 节点登录权限 | 无需 | 无需 | 无需 |
| 数据传输通道 | mTLS 1.3 + rsync 3.5.2（TCP 8730） | mTLS 1.3 + rsync 3.5.2（TCP 8730） | mTLS 1.3 + rsync 3.5.2（TCP 8730） |
| 卷扫描 | 只读 PVC | 只读 PVC 或精确到 PV 目录的只读 hostPath | 只读 PVC |
| 停写方式 | VAP 准入拦截 + PDB Eviction + Pod Watch 确认 | VAP 准入拦截 + PDB Eviction + Pod Watch 确认 | 控制器缩容到 0 / DaemonSet 调度暂停 + Pod Watch |
| 检查点文件 | `state.json`（v14） | `state.json`（v14） | `storage.json`（v4） |

## 四、统一迁移状态机（数据面停写切换视图）

无论是哪条路径，单卷的数据安全切换都遵循同一套单向状态流转：

1. **Prepared（准备就绪）**：目标临时 PVC/PV 已绑定，容量与拓扑预检通过。
2. **Precopying → PrecopyReady（在线预同步）**：源业务全程在线；`fast` 档在 Round 1 前后及后续轮次采集源端元数据快照，逐步把静止文件晋升进 `CleanMetaSet` 并落盘旁路文件。
3. **Stopped（停写确认）**：确认源业务 Pod 与底层容器已彻底退出且无额外挂载方。
4. **Copying → Copied（最终同步）**：
   - `fast` 档：双端并发扫描停写后元数据 → 排除已验证静止文件 → 仅同步脏文件（`--ignore-times --fsync --delete`）；若不满足任一安全前提自动回退全卷 `--checksum`。
   - `strict` 对整卷执行 `--checksum --fsync --delete`，随后并行计算两侧的完整内容摘要。
5. **Verified（校验放行）**：`fast` 通过双端结构树一致；`strict` 通过双端全量 SHA-256 一致；清理元数据旁路文件。
6. **Switching → Started（改绑与恢复）**：旧 PV 保持 `Retain`，原名 PVC 绑定新 PV，恢复业务并等待 Ready。

## 五、代码目录地图

| 目录 / 文件 | 职责 |
| --- | --- |
| `main.go`、`cmd/` | 注册 `node`、`pod`、`storage`、`config`、`images` 五个对外命令组 |
| `cmd/config/` | 注册 `config print defaults` 并输出 YAML |
| `internal/cli/` | 合并显式命令行参数与配置文件，处理共用的命令帮助和输出 |
| `internal/cli/workload/` | 编排 `node` 和 `pod` 共用的命令流程、进度展示和续跑参数 |
| `internal/config/` | 定义配置结构和默认值，严格解析配置文件，校验和读取仓库凭据 |
| `internal/kubeclient/` | 选择 kubeconfig，建立集群连接、Pod Watch、日志流和准入探测客户端 |
| `internal/toolassets/` | 读取内嵌镜像，校验镜像版本和摘要，发布双架构镜像 |
| `internal/nodemigrate/` | `node` 迁移主引擎、实例保护、镜像预热、`native_copier.go`、预同步与 `fast_meta_final_sync.go` |
| `internal/storagemigrate/` | `storage` 跨 SC 引擎、在线预同步、`fast_meta.go`（零 SSH 扫描 Pod）、容量探针与改绑 |
| `internal/filesystem/` | 只读卷扫描（`scan.go`）、SHA-256 清单（`manifest.go`）与元数据守卫核心算法（`meta_manifest.go`） |
| `internal/moverproto/` | mover JSON 事件协议、默认端口（8730）与镜像能力标签常量 |
| `internal/nodemigrate/pod_inspector.go`、`pod_exit.go` | 只读卷扫描、API 授权预检与退出事件确认 |
| `internal/nodemigrate/registry_secret.go` | 按命名空间和 Secret 名称预检权限，按需加载仓库凭据并管理任务级临时 Secret |
| `internal/progress/` | 终端动态进度条、纯文本模式与脱敏 JSON 报告渲染 |
| `tools/kube-migrate-mover/` | 集群内 mTLS mover 镜像源码（`serve` / `sync` / `protocol` / `inventory` / `check-mounts` / `meta-scan` / `verify`）与 Dockerfile |
| `tools/embed-tools/`、`tools/check-bundle/` | 双架构离线资源打包、校验与发布检查 |
