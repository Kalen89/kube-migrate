# 技术实现细节、设计取舍与实机案例

[English](design-details.md) | 简体中文

本文档记录 `kube-migrate` 核心机制的**具体实现方式**、**为什么这样设计（以及排除了哪些替代方案）**，沉淀了多轮架构评审结论，并附上 50 GiB+ PostgreSQL 18.7 三轮实机演进数据。

## 一、为什么用 mTLS 1.3 替代 OpenSSH 作为数据通道

早期版本及 `pv-migrate` 依赖在集群内临时启动 `sshd` + `rsync over SSH` 容器，存在三类痛点：镜像体积大且引入 OpenSSH 攻击面、容易触发容器内目录属主/权限检查报错（如 `/run/km-work` 权限严格校验）、难以承载结构化进度与能力协商。

**现行实现（[native_copier.go](../internal/nodemigrate/native_copier.go)、[tools/kube-migrate-mover/main.go](../tools/kube-migrate-mover/main.go)）**：

1. **每次复制独立签发短期信任链**：编排器在内存中为本次复制尝试生成独立的 Ed25519 自签 CA、服务端证书（绑定一次性 ClusterIP Service DNS 名）与客户端证书，按最小角色拆分挂载到只读 Secret（`0400`），复制结束即销毁。
2. **强制 TLS 1.3 双向认证 + 只读 chroot rsync**：源端 mover Pod 只读挂载源 PVC 并监听 **TCP 8730**；只有客户端证书校验通过后，源端才通过管道拉起 `rsync --daemon`（强制 `read only = yes`、`use chroot = yes`、`munge symlinks = no`，并拒绝 `copy-links` 等越界选项）。
3. **目标端本地透明代理**：目标端 `kube-migrate-mover sync` 在本地 `127.0.0.1` 随机端口建立回环监听，将 rsync TCP 流转发至源端 mTLS 8730，同时解析 `--info=progress2` 输出结构化 JSON 进度并写入 `/dev/termination-log`（支持进程中断后从 Pod 终止日志无损恢复实际同步耗时）。
4. **镜像协议检查**。打包时检查 mover 的 `transport=mtls` 和 `protocol=3` 标签。迁移时通过临时扫描 Pod 在两端空目录实际运行 mover 的元数据扫描，核对输出前缀。

## 二、核心架构抉择：为什么默认采用“一次性按需 mover”而非“常驻监听推送”

在 50 GiB PostgreSQL 初次实测停写耗时 **2 小时 1 分 6 秒**（其中停写后 `rsync --checksum` 独占 **1 小时 48 分 30 秒**）后，我们重点评估过两个方向：**方向 A（源端常驻 `inotify`/`fanotify` + SQLite 队列持续推送）** vs **方向 B（保留一次性分轮次 mover，根治停写后的全盘读盘）**。

最终选择 **方向 B 作为主干**，原因来自四个硬事实：

1. **必须先区分两件量级差 2,000 倍的“全卷检查”**：
   - **只扫元数据（`stat`：路径、大小、时间戳）**：1 万条目 / 53 GiB 仅需 **0.3–2.7 秒**；
   - **逐字节读文件内容（`rsync --checksum` 或全量 SHA-256）**：在 4–5 MiB/s 慢盘上单路要 **108 分钟**。
   问题根源不是“一次性 mover 每轮遍历目录慢”，而是**停写后默认跑了单线程全盘 `--checksum`**。
2. **“常驻监听”本身省不掉 `strict` 模式的全盘读**：
   - Linux 的 `inotify`/`fanotify` 存在事件队列溢出、节点重启丢状态、`mmap` 写入边界与跨 CSI 不可靠等问题，**无法仅凭内核事件证明逐字节零差异**。
   - 如果要求零信任字节级校验（`strict`），无论前面是常驻推送还是一次性预同步，停写后都必须全盘读一遍内容来算最终摘要；把“单路 `--checksum` + 复扫”优化为“并发读盘 + 复用摘要”收益远高于常驻守护进程。
3. **一次性 mover 的工程红利极大**：
   - 天然无长驻内存状态，断点续跑极其干净（检查点只存阶段和对象 UID），失败可确定性重来；
   - 一次 mover Pod 启停与清理实测仅 ~9–11 秒，对 90% 常见卷（数万至十余万文件）完全不是瓶颈；
   - `node` 与 `storage` 两条线可以共用同一套无状态复制编排。
4. **常驻监听的真实适用边界（保留为未来可选加速器）**：
   - 仅当面对**百万级以上海量小文件**（单次 `stat` 遍历都需数分钟）或**预同步后需长时间等待维护窗口的高写入热卷**时，才值得在 `node` 路径引入可选的短生命周期监听队列，且定位必须是“可随时丢弃回退的在线加速器”，绝不耦合主干一致性证明。
   - 若未来试点监听，需权衡：`inotify` 在 mover Pod 内无需 `CAP_SYS_ADMIN` 但受 `max_user_watches` 目录数限制和新建目录竞态影响；宿主机 `fanotify`（`FAN_MARK_MOUNT` / `FAN_MARK_FILESYSTEM`）为 O(1) watch 但需要 `CAP_SYS_ADMIN` 且在共享 `local-path` 文件系统上事件面会扩大到同盘其他业务。

## 三、`fast` 快速元数据守卫：实现原理与防撕裂证明

### 1. 为什么裸跑不带 `--checksum` 的 `rsync` 不够安全？

首先要厘清 Linux 文件系统时间戳的真实语义：

- **`atime` 可以关闭**（`noatime`/`relatime`），但 **`mtime` 和 `ctime` 在标准 Linux 文件系统（ext4 / XFS / Btrfs）上不能通过挂载选项关闭**（`lazytime` 仅延迟落盘，本机 `stat()` 仍实时可见最新值）。
- **但裸 `rsync` 默认只比对 `size + 秒级 mtime`**，存在两个经典漏洞：
  1. **同秒同大小覆写**：同一秒内先复制完再原位覆盖同大小字节，秒级 `mtime` 与 `size` 均未变（PostgreSQL 官方文件级备份文档专门警告过此场景）；
  2. **用户态伪造时间戳**：应用或工具调用 `utimensat` 可将 `mtime` 改回旧值。
- **加上 `dev + inode + 纳秒级 mtime + 纳秒级 ctime` 后防线质变**：任何用户态进程（含 root）都无法通过标准 syscall 伪造或回拨 `ctime`；任何替换文件都会改变 `inode` 和 `ctime`；纳秒精度堵住了绝大多数同秒改写。

### 2. 如何从数学上防止“在线预同步撕裂副本（Torn Copy）”溜进排除名单？

如果只在停写前最后一轮检查源端没变，存在一个隐蔽漏洞：假设文件 `A` 在 Round 1 正在被数据库改写，Round 1 拷走了一个**撕裂的半新半旧副本**且碰巧与最终文件同大小、同秒级 `mtime`；Round 2 裸 rsync 以为没变而跳过；停写时源端没再动 `A`——若只看 Round 2，就会把 Round 1 的撕裂副本误判为已对齐！

**`kube-migrate` 的防撕裂归纳证明（[meta_manifest.go](../internal/filesystem/meta_manifest.go)、[fast_meta_final_sync.go](../internal/nodemigrate/fast_meta_final_sync.go)）**：

```mermaid
sequenceDiagram
    participant S as 源卷 (运行中 -> 停写)
    participant E as kube-migrate 引擎
    participant T as 目标临时卷 (空 -> 预热 -> 对齐)

    Note over S,T: Round 1 (目标为空, --whole-file 全量复制)
    E->>S: 1. 采集 srcBefore_1 (纯 Lstat, 记录宿主机时钟 t0)
    S-->>T: 2. mTLS rsync --whole-file 复制全部文件
    E->>S: 3. 采集 srcAfter_1 (纯 Lstat, 记录宿主机时钟 t1)
    Note over E: 晋升条件 (BuildCleanMetaSet):<br/>同 Device & 时钟单调 & before==after (含 ino/mtime_ns/ctime_ns)<br/>& mtime,ctime < t0 - 2s -> 进入 CleanMetaSet (旁路 0600 gzip 落盘)

    Note over S,T: Round 2+（高写入场景按需启用）
    E->>S: 4. 采集 srcBefore_k, 排除 CleanMetaSet 中未变文件
    S-->>T: 5. mTLS rsync --allow-vanished --manifest-excludes (非 clean 文件强制 --ignore-times)
    E->>S: 6. 采集 srcAfter_k -> MergeCleanMetaSet 晋升新静止文件并更新旁路

    Note over S,T: 停写切换 (业务已停止, 挂载已归零)
    par 并发扫描停写后纯元数据 (~380ms)
        E->>S: 7a. final-meta-manifest (严格, 不允许 ENOENT)
        E->>T: 7b. final-meta-manifest
    end
    Note over E: 排除条件 (PlanFastFinalSync):<br/>在 CleanMetaSet 中 & srcStopped == clean (全字段纳秒级一致)<br/>& dstStopped 匹配 (type/mode/uid/gid/size/mtimeSec) & 无 glob 元字符
    S-->>T: 8. 最终 rsync --manifest-excludes --ignore-times --fsync --delete (仅传脏文件!)
    E->>S: 9. 并发 verify-tree 结构校验 (~160ms) -> 清理旁路 -> 改绑切换
```

**关键工程细节**：

1. **宿主机自时钟 + 2 秒安全窗**：`StartedAtUnixNano` 与 `FinishedAtUnixNano` 均在源端本机采集，彻底消除执行机与节点间的时钟偏移；要求文件的 `mtime` 与 `ctime` 严格早于 `t0 - 2s`，并校验跨轮次时钟单调递增，发现时钟回拨立刻作废证据并回退 `--checksum`。
2. **仅从强制复制轮次晋升**：Round 1 目标为空走 `--whole-file`，Round 2+ 对非 `clean` 文件走 `--ignore-times`（排除已 `clean` 文件）；任何在复制期间发生改写或落在 2 秒窗口内的文件绝不进入 `clean`，确保目标端不可能保留未检出的撕裂副本。
3. **0 字节静止文件纳入 `clean`**：0 字节普通文件同样走完整元数据校验并按文件大小降序排入排除列表（超出 20,000 条或 512 KiB 预算时优先排除大文件），避免停写后大量空文件被 `--ignore-times --fsync` 无谓重写。
4. **在线容忍 `ENOENT`，停写严格报错**：在线 `meta-manifest` 扫描运行中数据库时，若临时文件在 `WalkDir` 与 `Lstat` 之间消失（`ENOENT`），安全跳过该条目（且目录消失时 `fs.SkipDir` 防止孤儿子项）；停写后的 `final-meta-manifest` 禁止任何 `ENOENT`，同时前后各检查一次宿主机挂载边界。
5. **目标端比对秒级 `mtimeSec`**：rsync 传输协议默认保留秒级 `mtime`，因此源端跨轮次比对精确到纳秒 `mtime(ns) + ctime(ns) + inode`，而停写后与目标端核对采用 `type + mode + uid + gid + size + mtimeSec`；`AlreadyAligned` 跳过整卷 rsync 时同样检查目录与符号链接的 `mtimeSec`，防止漏掉空目录时间戳更新。
6. **旁路持久化支持 `resume`**：`CleanMetaSet` 压缩写入状态文件同目录的私有旁路文件（`0600`，原子写入），内部绑定 `OperationID + Namespace + PVCName + PVCUID + SourcePVUID + TargetPVUID`；不改动 `state.json` 检查点版本，校验通过或触发重试时幂等删除。
7. **明确的信任边界（为什么同时保留 `strict`）**：Linux ext4 上，若进程通过 `mmap(MAP_SHARED)` 对同一已脏内存页连续覆写，或遭遇磁盘静默位翻转（bit rot）/ 宿主机时间被刻意篡改，`mtime`/`ctime` 存在理论盲区。对零信任字节级要求的核心场景，使用 `--verification-mode strict`（可配 `--manifest-final-sync` 与 `--parallel-digest`）。

## 四、`storage`（SC → SC）如何零 SSH 复用同一套守卫

1. 三条迁移路径通过 [scan_pod.go](../internal/nodemigrate/scan_pod.go) 运行只读扫描。Pod 和 Node 执行 `inventory` 时验证实际镜像返回的协议。Storage 在预同步或停写之前，使用不挂卷的 `protocol` Pod 检查计划中的消费者节点和目标卷绑定节点。
2. **短暂只读 `meta-scan` Pod**：复用同一个 `kube-migrate-mover` 镜像执行 `kube-migrate-mover meta-scan --path=/volume --mode=... --base64`，以非特权、`ReadOnly: true` 挂载源 PVC 或目标临时 PVC，单行输出 `KM_META_MANIFEST_B64:<base64>`。
3. **三条专属加固**：
   - **防 kubelet 日志轮转截断**：kubelet 默认 10 MiB 轮转容器日志；`meta-scan --base64` 显式将单行 Base64 输出限制在 **8 MiB** 以内（足以覆盖约十万级文件），超限以退出码 3 干净退出并触发 `--checksum` 回退；
   - **防创建超时泄漏 Pod**：Pod 使用确定性命名 `meta-<copyID>-<side>`，即使 `Client.Create` 超时或取消，`defer` 仍通过 `context.WithoutCancel` 按名回查并核验操作标签后按 UID 删除，防止残留 Pod 占住 PVC；
   - **防跨挂点 `Device` 漂移与 `--target-size` 容量误判**：若 NFS 或动态 CSI 每次重挂导致 `st.Dev` 改变，`CleanMetaSet` 校验自动触发 `--checksum` 回退；`space.go` 目标探针同时计入预同步后已占用的块与 inode，避免 `--target-size` 误报空间不足。
4. 停写同步完成后，两侧各启动一个只读 `verify` Pod，通过容器终止消息返回内容或结构摘要。两份结果必须有相同的 SHA-256、条目数和总字节数。缺失或不匹配时保留原 PVC 并阻止切换。

## 五、其他关键取舍记录

| 讨论项 | 结论 | 核心理由 |
| --- | --- | --- |
| **用 `syncfs` 替代每文件 `--fsync`？** | **暂不默认替换** | `syncfs(dirfd)` 刷新的是**整个挂载点文件系统**。`local-path` 通常是宿主机共享大盘上的子目录，`syncfs` 会把同盘其他业务的脏页一并拖进停写窗口；且经过 0 字节排除后停写脏文件已降至几十个，保留 `--fsync` 更安全可控。 |
| **对大文件启用 rsync `--inplace`？** | **暂缓** | 中断会留下半更新的目标文件，破坏现有 [space.go](../internal/filesystem/space.go) 按临时文件原子替换模型计算的 scratch 空间预算，且影响稀疏文件与硬链接语义。 |
| **严格校验能否沿用复制前的摘要？** | 独立复核 | 最终同步后并发读取源和目标，验证实际落盘内容。 |
| **新 PV 保持 `Retain` 策略？** | **保持现状，显式告知** | `node` 的 `prepareVolume` 与 `validateInstance` 均要求目标 PV 为 `Retain` 以防切换阶段误删数据；若产品要求恢复原 StorageClass 回收策略，须独立设计恢复时点与 `verify` 兼容。 |

## 六、业界同类方案横向对比

| 方案 | 定位与机制 | 与 `kube-migrate` 的差异及借鉴点 |
| --- | --- | --- |
| **VolSync（`rsync-tls`）** | K8s Operator，mTLS rsync + CSI Snapshot 异步灾备 | `kube-migrate` 采用同路 mTLS rsync，但定位为无常驻 Operator 的单次迁移 CLI；未来可借鉴其 `VolumeSnapshot → 暂存 PVC` 模式解决 `storage` 路径的 `RWOP` 在线预热 |
| **pv-migrate** | 一次性离线 PVC 复制 CLI（SSH + rsync / rclone） | 早期版本使用其复制能力，当前由 `kube-migrate-mover` 通过 mTLS 传输数据 |
| **fpsync / rclone** | 多路并发目录同步 | 启发了并发读盘（`scan.go` 2–8 workers），但多路并发 `--delete` 易引发目录与删除竞态，因此最终同步仍保持单树收口 |
| **Syncthing v2 / Kopia / casync** | 持久化块级索引与内容分块去重 | 说明了热大文件块定位仍有读盘成本；未来若出现超大热文件主导停写，可在大文件上试点动态 `-B` 块大小 |
| **lsyncd / csync2 / fanotify** | 内核事件监听 + 持久化脏表 | 适合海量小文件在线追增量，但无法替代停写后完整性核对，留作后续可选加速器而非主干依赖 |

## 七、实战演进案例：三节点 K3s 测试集群 50 GiB+ PostgreSQL 18.7 三轮实机对比

在三节点 K3s 测试集群（`node-a` / `node-b` / `node-c`，Ubuntu 24.04，K3s v1.34.13，单路直接 I/O 读速约 4–5 MiB/s）上，对含 50 GiB 测试表（整卷约 53–58 GB、约 1 万条目）的 `app/postgres-0` 进行了三轮对照实测：

| 指标 | 第一轮（`node-a → node-b`，原版 `--checksum` + `strict`） | 第二轮（`node-b → node-c`，v1 `fast` 守卫，任务 `54958a5fa158a5a9`） | 第三轮（`node-c → node-b`，v2 `fast` + 0 字节 + Round 2 晋升 + **持续写入压测**，任务 `9a7e8dd61693bc73`） |
| --- | ---: | ---: | ---: |
| 整卷规模 | 53.15 GiB / 10,697 条目 | 54.08 GiB（58.07 GB）/ 9,992 条目 | 54.08 GiB（58.07 GB）/ 10,003 条目 |
| 在线预同步 | 4 轮合计 ~2h 25m（曾限速 50 MiB/s） | 2 轮合计 23m 06s（Round 1：22m 44s，Round 2： 1.21s） | 2 轮合计 35m 31s（Round 1：35m 05s，Round 2： **3.74s**） |
| 停写后判差（`manifest-diff`） | 无 | **373 ms** | **387 ms** |
| 排除命中 / 脏文件数 | 全卷扫描 | 排除 7,100 文件（58.04 GB），剩 **2,860** 脏文件（含 0 字节） | 排除 **9,951** 文件（58.04 GB，**99.95%**），仅剩 **20** 脏文件（27.50 MB） |
| 停写后最终同步（`final-sync`） | **1 小时 48 分 30 秒**（6,510 秒） | **12.05 秒** | **12.02 秒**（**提速 541 倍**） |
| 停写后校验 | **11 分 43 秒**（双端 SHA-256） | **161 ms**（`verify-tree`） | **163 ms**（`verify-tree`） |
| PVC 改绑 + PG 启动至 Ready | ~50 秒 | ~49.7 秒 | ~49.4 秒（改绑 16.6 秒 + 启动 32.5 秒） |
| **总停机窗口（`Stopped → Ready`）** | **2 小时 1 分 6 秒（7,266 秒）** | **62.53 秒** | **61.97 秒（缩短 117 倍）** |

### 第三轮持续写入验收摘要

- **在线持续写入**：整个 35.6 分钟在线预同步期间，后台脚本每 3 秒向 `km_live_write_20261213` 提交一行直至停写前 2 秒，累计提交 **672 行**（含 `kubectl exec + psql` 单次平均仅 ~180 ms）；同时在 Round 1 进行中突发写入 `km_round1_burst_20261213` 共 **5,000 行**（约 11.3 MB 含索引与 WAL 影响）。
- **多轮晋升实证**：Round 1 结束后锁定 `cleanFiles = 9,907`（58.036 GB）；Round 2 结束后晋升至 `cleanFiles = 9,970`（58.047 GB，新增 +11.3 MB），证实 Round 1 期间的突发写表在 Round 2 静止后被成功晋升进 `clean`。
- **零丢数核对**：目标 `node-b` 恢复后，持续写入表实查 **`672 / 672` 行（`bad_digest = 0`）**，突发写表实查 **`5,000 / 5,000` 行**，原 50 GiB 基准表 200 批 / 6,553,600 行及 6 个跨全表 `ctid` 采样行 `md5(payload)` **100% 一致**；原 StatefulSet 与 Service UID 均保持不变；旁路 `.fast-meta.*.gz` 文件在校验后自动清除。
- **停机窗口结构拆解**：62 秒停机中，数据面（判差 + 最终同步 + 校验）仅占 **12.6 秒（20%）**（其中真正 rsync 传数据仅 ~2.7 秒，其余为一次性 mover Pod 启停与清理），而 **49.4 秒（80%）** 来自 Kubernetes PVC 重建绑定与 PostgreSQL/Patroni 冷启动。
- **独立环境观测备注**：在 `node-a → node-b` 测试后曾观测到经 Service 执行 340 秒静默 SQL 在客户端 400 秒超时（直连 Pod IP 成功），因缺少迁移前同条件对照，建议作为集群网络空闲超时配置单独排查，不属于数据迁移一致性问题。

## 八、节点访问和停写确认

- 所有运行时操作通过 Kubernetes API 和集群内的 mTLS 通道完成。执行机无需节点账号、密钥、SSH 或容器运行时 socket 权限。
- Node 迁移通过 `nodes.hostPath` 设置统一的本地 PV 根目录，通过 `nodes.overrides` 以节点名称覆盖。扫描 Pod 只读挂载选中卷的具体目录。未指定根目录或使用 Pod 迁移时直接挂载 PVC。
- 扫描 Pod 直接运行 mover。卷清单以 gzip 压缩后按序分段写入日志。客户端检查分段顺序、压缩流完整性以及容器终止状态。扫描结果缺失时中止。只允许额外注入只读的时区 ConfigMap。清理前核对任务身份和 Pod UID。
- 驱逐前按名称执行 LIST 和 Watch，记录可重放的起点。删除时校验原 UID、节点和容器终止状态。缺少证据时停止切换，避免把强制删除当作已停写。
- 预热使用节点镜像列表及临时 Pod。内网或离线环境须确保节点可以获取所需镜像。
