# 高级操作与配置手册

[English](advanced-usage.md) | 简体中文

本手册面向需要自定义配置、调优大卷停写窗口、离线部署或处理故障续跑的运维与开发工程师。快速上手命令请先阅读 [README](../README.zh-CN.md)；核心架构与实现原理见 [架构总览](architecture.zh-CN.md) 与 [技术实现细节](design-details.zh-CN.md)。

## 一、配置优先级与默认模板

`kube-migrate` 采用三层配置覆盖规则：**命令行显式参数 > YAML 配置文件 > 内置默认值**。YAML 中的相对路径均以配置文件所在目录为基准解析。计划保存镜像地址、已有 Secret 的名称和迁移参数。自动创建拉取 Secret 时，`apply` 和 `resume` 从原配置文件重新读取认证信息。`pod` 和 `node` 还支持在 `resume` 时通过 `--rsync-bandwidth-limit` 和 `--rsync-memory-limit` 调整后续复制任务的限速与接收端内存上限。

生成与当前版本完全一致的静态默认配置（不连接集群）：

```bash
./kube-migrate-linux-amd64 config print defaults > migration.yaml
```

完整自定义模板示例：

```yaml
# 1. 迁移范围（有 namespaces 时只按白名单；省略或为空时按 excludeNamespaces 过滤）
namespaces: [app, infra]
excludeNamespaces: [kube-system, monitoring, logging]
# pod: postgres-0 # 仅供 pod plan，且 namespaces 中必须只有一个命名空间

# 2. 在线预同步与传输控制
precopy:
  enabled: true
  rounds: 1
  threshold: 0s
  minBytes: 2Gi
  minFiles: 20000
rsyncBandwidthLimit: 262144 # 单位 KiB/s（默认 256 MiB/s），0 表示在线不限速；停写后始终不限速
rsyncCompress: false

# 3. 停写校验档位与性能选项
verificationMode: auto # auto | fast | strict

# 4. 节点容量预留（按需自动抬高，不创建占位 Pod）
reserve:
  cpu: 200m
  memory: 256Mi
  pods: 2

# 5. 辅助 Pod 镜像与资源配额
# 内网仓库可填写 registry.example.com/migration
registry:
  repository: ""
  insecureSkipVerify: false
  # 匿名访问使用 null。Docker 登录用 auth: {dockerConfig: true}，账号密码用下方配置。
  auth: null
  # auth:
  #   username: kube-migrate
  #   password: "replace-with-registry-password"

helper:
  image: docker.io/library/busybox:1.36.1
  pullSecret: ""
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}
mover:
  image: docker.io/hardys99/kube-migrate-mover:v0.4.0
  pullSecret: ""
  sourceResources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}
  targetResources:
    requests: {cpu: 100m, memory: 256Mi}
    limits: {cpu: "1", memory: 2Gi}

# 6. node 迁移的本地 PV 根目录。留空时使用 PVC
nodes:
  hostPath: ""
  # overrides:
  #   worker-01: {hostPath: /mnt/local-path}
  #   worker-02: {hostPath: /data/k3s/storage}

# 7. 可选：额外业务 HTTP 健康检查（迁移前与全部迁移后执行）
healthChecks: []
# healthChecks:
#   - name: platform-health
#     url: https://platform.example.com/health
#     expectedStatus: 200
#     insecureSkipVerify: false
```

## 二、逐块自定义详解

### 1. 迁移范围（命名空间与单 Pod）

- **白名单优先**：指定 `--namespace`（可重复或逗号分隔）或 YAML `namespaces` 后，`excludeNamespaces` 不再生效。
- **黑名单兜底**：未设置白名单时默认排除 `kube-system`，可通过 `--exclude-namespace` 或 `excludeNamespaces` 追加排除命名空间。
- **单实例**使用 `pod plan -n <ns> --pod <name> --target <node>`。也可在 YAML 中设置 `pod: NAME`。省略 `--source` 时从 Pod 所在节点推断。
- **自动跳过的对象**：按命名空间盘点时自动跳过 DaemonSet 与静态 Pod；若显式 `--pod` 指向它们，计划阶段直接报错。

### 2. 在线预同步、限速与压缩

`node plan` 和 `pod plan` 可以通过 `--config` 读取 `precopy` 配置块。只需填写要调整的子项，省略的子项沿用默认值。例如，`precopy: {rounds: 2}` 将预同步改为两轮，`precopy: {enabled: false}` 关闭预同步。`storage plan` 使用命令行参数。

| 参数 / YAML 键 | 默认值 | 说明与调优建议 |
| --- | --- | --- |
| `--precopy` / `precopy.enabled` | `true` | 在业务运行期间先同步存量数据；设为 `false` 则停写后一次性离线复制 |
| `--precopy-rounds` / `precopy.rounds` | `1` | 允许 `1–20` 轮。首次复制期间变更量大时可显式设为 `2` |
| `--precopy-threshold` / `precopy.threshold` | `0s` | `0s` 表示跑满指定轮数即进入停写；设为正时长（如 `45s`）则要求某轮 rsync 容器实测耗时不超过该阈值才允许停写 |
| `--precopy-min-bytes` / `precopy.minBytes` | `2Gi` | 源卷实际占用低于该容量**且**条目数低于 `precopy.minFiles` 时跳过预同步，直接停写复制；设为 `0` 强制所有卷走预同步 |
| `--precopy-min-files` / `precopy.minFiles` | `20000` | 小文件密集卷的预同步触发下限 |
| `--rsync-bandwidth-limit` / `rsyncBandwidthLimit` | `262144` | 单位 KiB/s（默认 `256 MiB/s`），**仅对在线预同步生效**；`0` 表示在线不限速；停写后最终同步、重试与离线复制始终不限速 |
| `--rsync-compress` / `rsyncCompress` | `false` | 开启 rsync 压缩；内网高速链路建议保持 `false`，跨低带宽链路且数据可压缩时可开启 |

**在途动态调速与内存上限**：执行 `pod resume` / `node resume` 时可通过 `--rsync-bandwidth-limit` 修改后续新建在线预同步 Pod 的速率，通过 `--rsync-memory-limit` 调整后续新建接收端 mover 的内存上限，无需重建计划：

```bash
# 将后续在线预同步调整为不限速，并将接收端内存上限调整为 4Gi
./kube-migrate-linux-amd64 pod resume \
  --state /opt/node-migration/task-001/state.json \
  --rsync-bandwidth-limit 0 \
  --rsync-memory-limit 4Gi \
  --allow-downtime
```

### 3. 校验档位（`auto` / `fast` / `strict`）与大卷调优

`--verification-mode` / `verificationMode` 在 `plan` 阶段解析并固化到检查点：

- **`auto`（默认）**：按计划内所有 PVC 的申请容量总和分档，合计 `<= 10 GiB` 自动选 `strict`，超过 `10 GiB` 自动选 `fast`。
- **`fast`（大卷低停机推荐）**：
  - 在线 Round 1（空目标 `--whole-file`）前后记录源端纯元数据快照（`dev + inode + size + mode + uid + gid + mtime(ns) + ctime(ns)`），结合 2 秒安全窗建立 `CleanMetaSet`，后续在线轮次自动用 `--manifest-excludes` 跳过已静止文件并继续晋升新静止文件，同时原子落盘私有旁路文件以支持 `resume`；
  - 停写后双端并发扫描元数据（毫秒级），排除已验证静止文件，仅对活跃/变动文件执行 `--ignore-times --fsync --delete` 同步（若双端已完全对齐则跳过 rsync），再执行双端 `verify-tree` 结构一致性比对；
  - 如遇到宿主机时钟回拨、设备变化、旁路缺失或重试等情况，**自动回退到整卷 `--checksum`**，不牺牲安全性。
- **`strict`（零信任字节级强校验）**：
  - 先完成停写后的最终同步，再并行读取两端完整内容。只有 SHA-256、条目数、字节数都一致才允许改绑。

### 4. 容量预留与辅助 Pod 资源配置

- **`reserve`（节点级预留）**：用于预检“目标已有负载 + 待迁入负载 + 迁移预留”是否超过目标节点 Allocatable，不会创建占位 Pod；若填写值低于辅助 Pod 实际需求，程序会自动抬高。
- **`helper.resources` / `mover.sourceResources` / `mover.targetResources`**：分别控制绑定与预热 Pod、源端 mover Pod、目标端 mover Pod 的 `requests` 与 `limits`。`requests` 与 `limits` 须为正数且 `requests <= limits`。
- **目标端 mover 内存上限**：默认 `mover.targetResources.limits.memory` 为 `2Gi`（`requests` 为 `256Mi`），用于避免 cgroup v1 环境下大卷高写入导致未刷盘脏页与内核 slab 堆积触发 `OOMKilled`。
- **命名空间配额检查**：ResourceQuota 与 LimitRange 按预热、绑定、在线预同步、停写最终同步、业务替换各阶段的新增峰值独立计算，不会按每个命名空间重复扣除整节点 `reserve`。

### 5. 镜像与运行时端点

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `registry.repository` / `--registry` | 空 | 迁移镜像的内网仓库及项目路径 |
| `registry.insecureSkipVerify` | `false` | 仅 `images push` 跳过目标仓库的 HTTPS 证书校验 |
| `registry.auth` | `null` | 推送和自动创建拉取 Secret 共用的仓库认证。省略时匿名，`{dockerConfig: true}` 使用 Docker 登录凭据 |
| `helper.pullSecret` | 空 | BusyBox 辅助 Pod 引用的已有 Secret |
| `mover.pullSecret` | 空 | 复制、扫描和协议检查 Pod 引用的已有 Secret |
| `mover.image` / `--mover-image` | `docker.io/hardys99/kube-migrate-mover:v0.4.0` | 两端统一使用当前 mTLS mover，协议版本 4 |
| `helper.image` / `--helper-image` | `docker.io/library/busybox:1.36.1` | 用于绑定目标临时 PVC |
| `nodes.hostPath` | 空 | 仅用于 node 的本地 PV 扫描。设置时填规范的绝对目录 |
| `nodes.overrides.<节点名>.hostPath` | 继承统一设置 | 精确匹配 Kubernetes Node 的 metadata.name |

镜像和资源配置只接受上表及示例中的字段。使用 `config print defaults` 生成当前模板。

### 6. 网络策略、节点目录与权限

- **集群内数据面（mTLS 1.3）**：原生 mover 在 PVC 所在命名空间内创建源/目标 Pod、一次性 ClusterIP Service（**TCP 8730**）与存放短期 Ed25519 CA 及双端证书的 Secret（权限 `0400`），每轮结束后自动清理。若命名空间开启了 NetworkPolicy，请放行：
  - 目标 mover Pod 访问源 mover Service 的 **TCP 8730**（以及 DNS 解析）；
  - 可用标签 `kube-migrate.io/operation=<操作 ID>` 精准定位本次任务的辅助资源。
- **访问权限**。三条路径都无需节点登录。Node 和 Pod 迁移需要 `watch pods` 和 `create pods/eviction`。卷扫描通过 `get pods/log` 读取清单。只读扫描 Pod 不挂载 ServiceAccount 令牌。
- **挂载范围**。只有 `node` 读取节点根目录配置。默认通过 PVC 扫描。指定目录时，工具检查源和目标 PV 是否都位于各自根目录内，然后只读挂载实际 PV 目录。目录须存在，路径不能是 `/`、包含 `..` 或非规范分隔符。不要使用符号链接或由业务用户管理的父目录。集群若禁止 hostPath，可使用默认的 PVC 扫描。数据复制通过双端 PVC 和 mTLS 完成。
- **停写保护**。原 Pod 删除时缺少终止记录，或者 Watch 中断、资源版本过期、节点失联，工具会暂停。续跑依赖原检查点与可重放的事件。不要强删 Pod。

### 7. 业务 HTTP 健康检查

`healthChecks` 在迁移前和整批实例恢复后各执行一次 HTTP GET（不跟随重定向；URL 不允许内嵌凭据、query 或 fragment），用于补充 Pod Ready 之外的平台级联通验证。请使用稳定的 Service、Ingress 或 VIP 地址，不要填迁移期间会变化的 Pod IP。

### 8. 跨 StorageClass（`storage`）高级选项

`storage` 子命令不依赖宿主机 SSH，支持对单个 Deployment、DaemonSet 或 StatefulSet 的 PVC 迁移到 `--to`（当待迁 PVC 属于单一源 StorageClass 时可省略 `--from` 自动推断，存在多个源 StorageClass 时显式指定 `--from`）：

```bash
./kube-migrate-linux-amd64 storage plan \
  -n app \
  --workload sts/postgres \
  --to longhorn \
  --target-size 100Gi \
  --verification-mode auto \
  --precopy-rounds 1 \
  --rsync-bandwidth-limit 262144 \
  --mover-image docker.io/hardys99/kube-migrate-mover:v0.4.0 \
  --state /opt/storage-migration/pg/storage.json

./kube-migrate-linux-amd64 storage apply \
  --state /opt/storage-migration/pg/storage.json \
  --allow-downtime

./kube-migrate-linux-amd64 storage verify \
  --state /opt/storage-migration/pg/storage.json
```

关键说明：

- `--target-size`：统一调整每个目标 PVC 容量（省略则沿用源 PVC 请求）；支持缩容前的实际容量与 inode 测量，且已兼容在线预同步后的已用空间核算，不会重复扣减。
- `--verification-mode` 与 `node` 采用相同分档。停写后并行对两侧执行只读校验，严格模式比较完整内容摘要，快速模式比较结构摘要。
- **`fast` 零 SSH 实现**：通过短暂只读 `kube-migrate-mover meta-scan --base64` Pod 挂载源/目标 PVC 采集元数据；若跨 Pod 重挂导致文件系统 `Device` 变化或日志超过 8 MiB 上限，自动回退整卷 `--checksum`。
- **`ReadWriteOncePod`（RWOP）与无消费者卷**：自动跳过在线预同步，停写后再复制。

## 三、离线环境与双架构交付

1. **构建离线产物（在联网 Docker Buildx 构建机）**：

```bash
# 1. 构建并校验 amd64/arm64 mTLS mover 及默认辅助镜像归档
make images IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
# 默认从 Docker Hub（docker.io）下载 BusyBox。DOCKER_HUB_MIRROR 仅覆盖构建时的下载地址，归档标签保持不变。

# 2. 验证内嵌包并生成双架构发布件与随包文档压缩包
make test-bundled IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
make bundle VERSION=0.4.0 IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
```

### 内网仓库和拉取凭据

现场提供已有的 HTTPS Registry 和项目。建议将仓库 CA 安装到执行机和所有参与迁移的节点。选择与执行机架构匹配的程序，运行 `--version` 确认包含 `bundled=true`。以下示例使用 AMD64 交付程序。

**推送镜像**时，执行机需要目标项目的推送和读取权限。修改 [offline.yaml](../examples/offline.yaml) 的 `registry.repository` 后执行以下命令。

```bash
./kube-migrate-linux-amd64 images push --config examples/offline.yaml
```

使用自签名证书且暂时无法配置执行机信任时，可在受控内网设置 `registry.insecureSkipVerify: true`。推送仍强制使用 HTTPS，但无法验证仓库身份，凭据和镜像有被截获或篡改的风险。该设置只作用于本次推送的仓库主机和端口。其他主机的令牌服务、重定向、Kubernetes API、节点拉取镜像和迁移 mTLS 均不受影响。

匿名仓库可省略 `registry.auth` 或设为 `null`。需要认证时从下表选择一种方式。

| 认证方式 | 配置 | 说明 |
| --- | --- | --- |
| 账号密码 | `registry.auth.username` 和 `registry.auth.password` | 密码为不超过 64 KiB 的非空单行字符串。配置文件权限建议设为 0600，禁止提交到版本库 |
| Docker 登录凭据 | `auth: {dockerConfig: true}` | 读取 `~/.docker/config.json`，也可以用 `DOCKER_CONFIG` 指定存放 `config.json` 的目录 |

Docker 的 `auths` 按仓库主机和端口匹配。若 `config.json` 引用了 `credsStore` 或 `credHelpers`，执行机还须具备相应的凭据助手及可访问的凭据存储。只复制使用 macOS 钥匙串的配置文件到 Linux 通常无法认证。

`dockerConfig: true` 与 `username`、`password` 互斥。`images push` 省略 `--config` 时默认使用 Docker 登录凭据。可同时提供 `--username` 和 `--password-stdin` 覆盖本次推送凭据。

```bash
./kube-migrate-linux-amd64 images push \
  --registry registry.example.com/migration \
  --username kube-migrate --password-stdin < /secure/registry-password
```

工具在上传前检查两个标签，跳过摘要相同的标签，发现摘要冲突则停止。待上传的多架构索引直接写入各自的目标标签，随后回读并核对摘要。网络中断后可以重新运行。如果多个发布者可能同时推送同一标签，请在仓库端开启标签不可变策略。

**镜像拉取**按 helper 和 mover 分别选择凭据。下面的配置适用于两个镜像都使用现有只读 Secret 的环境。

```yaml
registry:
  repository: registry.example.com/migration
  insecureSkipVerify: false
  auth: {dockerConfig: true}
helper:
  pullSecret: helper-read
mover:
  pullSecret: mover-read
```

- 已填写的 Secret 必须存在于对应 Pod 所在的命名空间。两个镜像可以引用同一个名称。工具不会改写或删除这些 Secret。
- 若执行阶段需要拉取辅助镜像、未指定对应的 Secret 且配置了 `auth`，工具会在所需的命名空间各创建一个只含目标仓库登录凭据的 `km-pull-<任务 ID>`。创建前，通过 Kubernetes 自身权限审查（SSAR）检查每个命名空间的 `create secrets` 权限，以及该名称的 `get secrets` 和 `delete secrets` 权限。
- 临时 Secret 使用仓库账号的实际权限。若账号可推送，临时 Secret 也包含该权限。仅允许集群拉取时，为两个镜像指定已有的只读 Secret。
- `plan` 解析 YAML 并校验凭据绑定，不访问 Docker 登录信息，检查点只保存配置路径、镜像地址和 Secret 引用。`apply` 和 `resume` 在确认需要临时 Secret 且权限预检通过后才读取凭据。无卷的工作负载、仅启动或验证的阶段，以及两个镜像均使用已有 Secret 的任务会跳过凭据读取。
- 本次执行正常结束或返回错误时，工具都会尝试清理自己的临时 Secret。进程被强制终止后，仍需使用临时凭据的续跑会核对残留 Secret 的归属和内容。仅剩启动或验证时，续跑只检查任务 Secret 的元数据并提示人工核对，不自动删除残留对象。若确认属于当前任务但凭据已经轮换，请核对归属后手工删除该 Secret，再执行 `resume`。
- 指定内网仓库且不填写 `auth` 和 `pullSecret` 时，工具不创建 Secret，也不向辅助 Pod 传递业务模板的拉取凭据。工具不改写业务模板或 ServiceAccount。

**创建计划**时，三种迁移可复用同一个配置文件。`storage plan` 只读取仓库、镜像地址和拉取 Secret，其他迁移参数仍从命令行读取。

```bash
./kube-migrate-linux-amd64 storage plan -n app \
  --workload sts/postgres --to fast-storage --config examples/offline.yaml
```

`registry.repository` 替换默认辅助镜像的仓库和项目，保留镜像名和版本。配置中的自定义镜像与仓库冲突时需要选择一种配置。显式的 `--helper-image` 和 `--mover-image` 优先。

使用账号密码时必须填写 YAML 中的 `registry.repository`。`--registry` 可覆盖同一主机和端口下的项目路径。使用 `dockerConfig: true` 时也可省略 YAML 仓库地址，由 `--registry` 指定。计划时及执行中需要读取凭据时，都会核对生效的仓库与使用这些凭据的镜像地址。业务镜像和 init 容器镜像须在目标节点可用。

## 四、状态目录、断点续跑与差异诊断

### 状态目录结构（默认 `.kube-migrate/`，权限 `0700`）

`plan` 自动创建状态目录和检查点文件。`node`、`pod` 默认使用 `.kube-migrate/state.json`（v14），`storage` 使用 `.kube-migrate/storage.json`（v4）。工具只接受当前格式。

| 文件 | 作用 | 注意事项 |
| --- | --- | --- |
| `state.json` / `storage.json` | 私有事务检查点，记录实例身份、卷绑定、阶段与校验记录 | 含应用配置，不可公开；续跑前**禁止删除或手改** |
| `*.log` | 追加写入的结构化详尽运行日志 | 定位失败原因的首选来源 |
| `*.report.json` | 原子刷新的脱敏实时进度报告（含 `ActiveStage` 与各阶段毫秒级 `Events`） | 只读观测，字段详解见 [迁移日志与结果清单](logging.zh-CN.md#脱敏进度报告statejsonreportjson) |
| `*.lock` | 文件互斥锁 | 防止多进程同时操作同一任务 |
| `*.fast-meta.<hash>.gz` | `fast` 档预同步元数据旁路文件（权限 `0600`） | 支持 `resume` 延续元数据守卫；校验通过或触发重试后自动清理 |

提取停写窗口各阶段耗时：

```bash
jq -r '.Events[] | select(.status == "succeeded")
  | select(.stage | IN("stop-writes", "manifest-diff", "final-sync", "verify-tree", "parallel-digests", "start-workload"))
  | [.resource, .stage, .startedAt, .finishedAt, .elapsedMillis] | @tsv' \
  /opt/node-migration/task-001/state.json.report.json
```

## 五、高频实战操作案例

以下命令均使用独立 `--state` 目录；如未列出 `apply` / `verify`，检查计划后使用相同 `--state` 执行 `node apply --allow-downtime` 与 `node verify`。

### 案例 1：使用内置 Demo 验证全链路一致性

```bash
kubectl apply -f examples/demo.yaml
kubectl -n migration-demo wait --for=condition=Ready pod/app-0 --timeout=180s

TOKEN="migration-demo-$(date -u +%Y%m%dT%H%M%SZ)-$$"
printf '%s\n' "$TOKEN" | kubectl -n migration-demo exec -i app-0 -- sh -c 'cat > /data/migration-token'
BEFORE_SHA=$(kubectl -n migration-demo exec app-0 -- sha256sum /data/migration-token)

SRC_NODE=$(kubectl -n migration-demo get pod app-0 -o jsonpath='{.spec.nodeName}')
./kube-migrate-linux-amd64 node plan \
  --source "$SRC_NODE" --target worker-new --namespace migration-demo \
  --state /opt/node-migration/demo/state.json
./kube-migrate-linux-amd64 node apply --state /opt/node-migration/demo/state.json --allow-downtime
./kube-migrate-linux-amd64 node verify --state /opt/node-migration/demo/state.json

AFTER_SHA=$(kubectl -n migration-demo exec app-0 -- sha256sum /data/migration-token)
test "$BEFORE_SHA" = "$AFTER_SHA"
```

### 案例 2：多副本 StatefulSet 单实例多块 PVC

```bash
./kube-migrate-linux-amd64 pod plan \
  -n middleware --pod db-0 --target worker-new \
  --state /opt/node-migration/db/state.json
./kube-migrate-linux-amd64 pod apply --state /opt/node-migration/db/state.json --allow-downtime
./kube-migrate-linux-amd64 pod verify --state /opt/node-migration/db/state.json
```

同一实例下的全部 PVC（如 `data-db-0` 与 `logs-db-0`）自动发现，**全部校验通过后才统一改绑**，其他副本保持在线。

### 案例 3：无状态 Deployment 实例迁移

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace frontend \
  --state /opt/node-migration/frontend/state.json
```

目标端替换 Pod 归属原 ReplicaSet（命名 `<原 ReplicaSet 名>-<5 位固定后缀>`），原控制器模板不变。

### 案例 4：多命名空间批量迁出

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new \
  --namespace middleware,platform \
  --state /opt/node-migration/multi-ns/state.json
```

### 案例 5：机械盘或共享盘低负载限速

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --config examples/low-impact.yaml \
  --state /opt/node-migration/low-impact/state.json
```

将在线预同步限制为 `20 MiB/s`（`20480 KiB/s`）。此设置只影响在线传输。

### 案例 6：按预同步收敛阈值控制是否进入停写

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --config examples/threshold.yaml \
  --state /opt/node-migration/threshold/state.json
```

最多尝试 2 轮，任一轮 rsync 耗时 `<= 45s` 才进入停写。未达标时源服务继续运行。

### 案例 7：小卷或可接受全量离线窗口时跳过预同步

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --precopy=false --state /opt/node-migration/no-precopy/state.json
```

### 案例 8：离线集群迁移

按[内网仓库和拉取凭据](#内网仓库和拉取凭据)推送辅助镜像并准备凭据，再单独检查业务镜像。

### 案例 9：统一目录和单节点覆盖

将以下内容写入 `migration.yaml`。`worker-old` 的 PV 位于 `/var/lib/rancher/k3s/storage` 下，`worker-new` 的 PV 位于 `/mnt/local-path` 下。目录配置只约束扫描，不会改变 provisioner 设置。

```yaml
nodes:
  hostPath: /var/lib/rancher/k3s/storage
  overrides:
    worker-new:
      hostPath: /mnt/local-path
```

```bash
./kube-migrate-linux-amd64 node plan --source worker-old --target worker-new -n app --config migration.yaml
```

### 案例 10：启用额外平台 HTTP 健康检查

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new --namespace app \
  --config examples/health-check.yaml \
  --state /opt/node-migration/with-health/state.json
```

### 案例 11：已 cordon 源节点迁出

已处于 `SchedulingDisabled` 状态的源节点仍可正常生成计划与迁移；完成后自动保持其原先的 cordon 状态，不会误解除隔离。

## 六、常见问题排查

| 现象或报错 | 处理方式 |
| --- | --- |
| 状态文件已存在 | 用 `status` 查看当前任务；原任务使用 `resume`，新任务换新状态目录 |
| 源或目标不是 Node 名称 | 用 `kubectl get nodes -o wide` 核对第一列名称及 InternalIP |
| mover 标签不匹配 | 在源、目标节点检查镜像是否为当前协议版本。使用创建任务的版本完成在途迁移。 |
| NetworkPolicy 拦截数据复制 | 放行 PVC 命名空间内目标 mover Pod 访问源 mover Service 的 **TCP 8730** |
| Eviction 被 PDB 阻止 | 检查同组其他副本是否 Ready 以及 PDB 配置，处理后续跑 |
| 容量或配额预检失败 | 核对目标节点 requests、Pod 上限、磁盘剩余空间 / inode 及命名空间 ResourceQuota / LimitRange |
| 显式预同步阈值未达标 | 源实例仍在线不受影响；评估写入负载或适当放宽限速后 `resume` |
| 复制或校验失败 | 保留原状态文件与保护状态，定位日志修复原因后执行 `resume` |
| 修改 YAML 后 `resume` 无变化 | `resume` 沿用检查点固化参数；在途仅支持通过 `resume --rsync-bandwidth-limit` 与 `--rsync-memory-limit` 调整后续新建复制的限速与接收端内存上限 |
