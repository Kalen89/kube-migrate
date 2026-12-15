# kube-migrate

[English](README.md) | 简体中文

`kube-migrate` 是面向标准 Kubernetes 与 K3s 的同集群工作负载及持久化数据卷迁移命令行工具。它将卷预热、在线预同步、停写切换、数据校验、PVC 改绑与实例恢复编排为可中断、可续跑的事务流程，适用于本地盘（`rancher.io/local-path`）跨节点搬迁与跨 StorageClass 存储迁移。

> 升级前请按[升级清单](CHANGELOG.zh-CN.md#升级清单)核对在途任务、自动化脚本和镜像。新任务使用 mover v0.4.0，旧任务用原版本完成。

## 核心能力速览

| 迁移路径 | 命令入口 | 适用场景 | 数据通道与依赖 |
| --- | --- | --- | --- |
| **Pod → Pod** | `pod plan` | 精确搬迁单个 StatefulSet 或单副本 Deployment 实例及全部 PVC，自动推断源节点 | Kubernetes API、只读 PVC 扫描、集群内 mTLS 1.3（TCP 8730） |
| **Node → Node** | `node plan` | 按命名空间将源节点上的业务 Pod 与 local-path PVC 迁往目标节点 | Kubernetes API、只读 PVC 或 hostPath 扫描、集群内 mTLS 1.3（TCP 8730） |
| **SC → SC** | `storage plan` | 将同一集群内 Deployment、DaemonSet 或 StatefulSet 的 PVC 迁至新 StorageClass（自动推断源 StorageClass，支持扩容） | **纯 Kubernetes API，零 SSH**，集群内 mTLS 1.3（TCP 8730） |

## 文档导航

- [权限清单](docs/permissions.zh-CN.md) 按迁移路径列出 Kubernetes RBAC、镜像仓库、节点和本地文件要求。
- [三条迁移路径的 E2E 快速验证](docs/e2e.zh-CN.md) 提供运行命令、通过标准、测试资源清理和失败排查步骤。
- [快速开始](#快速开始) · [迁移配置文件](#迁移配置文件) · [为不同节点指定目录](#为不同节点指定目录) · [支持范围](#支持范围)
- **[高级操作与配置手册](docs/advanced-usage.zh-CN.md)**：完整 YAML 配置项、每块自定义方法、限速与校验调优、离线交付、断点续跑、11 个实战操作案例与故障排查
- **[架构总览（3–5 分钟读懂大框架）](docs/architecture.zh-CN.md)**：核心技术栈、系统分层图、`Pod → Pod` / `Node → Node` / `SC → SC` 实现框架与代码目录地图
- **[技术实现细节与设计总结](docs/design-details.zh-CN.md)**：mTLS 1.3 传输、为什么选择一次性 mover、快速元数据守卫防撕裂证明、业界同类方案对比与 50 GiB PostgreSQL 三轮实机压测案例
- 专题边界参考：[业务迁移与恢复边界](docs/workloads.zh-CN.md) · [跨 StorageClass 迁移说明](docs/storage-class.zh-CN.md) · [预同步收敛条件](docs/precopy.zh-CN.md) · [日志与进度报告](docs/logging.zh-CN.md)

## 快速开始

使用默认值时可直接运行下面的命令。要调整节点目录、预同步或资源用量，请先准备 [migration.yaml](#迁移配置文件)，在 `node plan` 或 `pod plan` 命令中加上 `--config migration.yaml`。

### 1. 准备主程序

按执行机架构获取单文件发布产物并验证：

```bash
sha256sum -c kube-migrate-linux-amd64.sha256
chmod +x kube-migrate-linux-amd64
./kube-migrate-linux-amd64 --version
```

确认节点与凭据就绪：

- 执行机可访问集群 kubeconfig（自动识别 `KUBECONFIG`、`~/.kube/config`、`/etc/kubernetes/admin.conf`、`/etc/rancher/k3s/k3s.yaml`）。
- 三种迁移均无需 SSH、节点密钥或访问容器运行时 socket。提前确认所需镜像可拉取或已缓存。离线环境须预先分发镜像。
- `pod` 和 `node` 在业务命名空间需要 `watch pods` 和 `create pods/eviction`。卷扫描使用 `get pods/log` 读取清单，扫描程序已内置到 mover 镜像，无需授予 `pods/exec`。
- `node` 默认通过 PVC 扫描。需要直接读取本地 PV 目录时，可以[统一设置根目录或按节点覆盖](#为不同节点指定目录)。
- `--source` 与 `--target` 填写 `kubectl get nodes` 第一列的 **Node 名称**；`pod plan` 省略 `--source` 时自动从 Pod 所在节点推断。

### 2. Pod → Pod：精确迁移单个实例

只需搬迁单个业务实例时，直接使用 `pod` 子命令，省略 `--source` 自动推断源节点，省略 `--state` 自动生成检查点到 `.kube-migrate/state.json`：

```bash
# 1. 生成单实例迁移计划（只读预检，完成后自动打印检查点路径与下一步命令）
./kube-migrate-linux-amd64 pod plan \
  -n app \
  --pod postgres-0 \
  --target worker-new

# 2. 核对计划清单后执行切换（需显式授权停写窗口）
./kube-migrate-linux-amd64 pod apply --allow-downtime
```

> 如需并行管理多个独立任务，可通过 `--state /opt/node-migration/pg/state.json` 指定自定义路径（文件及其目录均由 `plan` 自动创建）。

### 3. Node → Node：按命名空间批量迁出源节点

```bash
# 查看节点名
kubectl get nodes -o wide

# 1. 生成迁移计划（只读预检，不驱逐业务；默认排除 kube-system）
./kube-migrate-linux-amd64 node plan \
  --source worker-old \
  --target worker-new \
  -n app

# 2. 核对计划清单后执行切换（需显式授权停写窗口）
./kube-migrate-linux-amd64 node apply --allow-downtime
```

### 4. SC → SC：同集群跨 StorageClass 迁移

将指定工作负载的 PVC 迁往 `longhorn`：当工作负载待迁 PVC 属于单一源 StorageClass 时可省略 `--from` 自动推断（多源 StorageClass 时按提示显式指定 `--from`）；可选 `--target-size` 调整目标容量，省略则沿用原容量：

```bash
./kube-migrate-linux-amd64 storage plan \
  -n app \
  --workload sts/my-service \
  --to longhorn \
  --target-size 50Gi

./kube-migrate-linux-amd64 storage apply --allow-downtime
./kube-migrate-linux-amd64 storage status
./kube-migrate-linux-amd64 storage verify
```

### 5. 查看状态、失败续跑与结果复查

`pod`、`node`、`storage` 均支持一致的 `status`、`resume`、`verify` 操作：

```bash
# 查看本地检查点状态（pod / node 支持 --json 输出脱敏报告）
./kube-migrate-linux-amd64 pod status

# 修复异常后使用原状态文件续跑（勿删除状态目录）
./kube-migrate-linux-amd64 pod resume --allow-downtime

# 独立复查最终状态与绑定
./kube-migrate-linux-amd64 pod verify
```

> `plan` 会自动创建状态目录（权限 `0700`）并生成检查点文件：`pod` / `node` 默认保存在 `.kube-migrate/state.json`（详细日志 `.kube-migrate/state.json.log`，实时脱敏进度报告 `.kube-migrate/state.json.report.json`），`storage` 默认保存在 `.kube-migrate/storage.json`。 仅接受当前格式，`node` 和 `pod` 使用 v14，`storage` 使用 v4。请用创建任务的版本完成在途迁移。

## 迁移配置文件

`node plan` 和 `pod plan` 通过 `--config` 读取 YAML。`storage plan` 使用相同的仓库、镜像及拉取凭据配置，其余设置使用[命令行参数](docs/storage-class.zh-CN.md)。命令行参数优先。创建计划后镜像地址和 Secret 名称固定。需要自动创建拉取 Secret 的执行或续跑阶段会读取原路径上的配置文件及指定的凭据。

### 生成和加载配置

在本地生成与当前程序匹配的默认配置，无需连接集群。如果已有 `migration.yaml`，请跳过生成步骤，避免覆盖文件。

```bash
./kube-migrate-linux-amd64 config print defaults > migration.yaml
```

按需编辑后，先生成迁移计划。下面的命令只选择 `app` 命名空间。

```bash
./kube-migrate-linux-amd64 node plan \
  --source worker-old --target worker-new -n app \
  --config migration.yaml
```

### 无外网时使用内网镜像仓库

准备执行机和集群节点都能访问并信任的 HTTPS 仓库。可参考 [offline.yaml](examples/offline.yaml) 编辑 `migration.yaml`。以下示例让 helper 复用已有的拉取 Secret，mover 使用工具创建的临时 Secret。

```yaml
registry:
  repository: registry.example.com/migration
  insecureSkipVerify: false
  auth: {dockerConfig: true}

helper:
  pullSecret: existing-helper-pull
mover:
  pullSecret: ""
```

- 匿名仓库省略 `auth`，两个 `pullSecret` 均留空。
- 建议使用本机 Docker 登录凭据。使用 `username` 和 `password` 时，建议将配置文件权限设为 `0600`，切勿提交到版本库。
- `registry.insecureSkipVerify` 默认关闭。临时设为 `true` 可在可信内网跳过推送目标的 HTTPS 证书校验。节点拉取镜像仍需信任仓库证书。
- 两个镜像可分别指定已有的 Secret。执行中需要拉取镜像且缺少显式 Secret 时，工具会先通过 Kubernetes 自身权限审查（SSAR）确认对应命名空间的创建权限和同名 Secret 的读取、删除权限，再创建临时 Secret。每个所需命名空间共用一个 `km-pull-<任务 ID>`，本次执行结束时尝试清理。

**临时 Secret 保留账号原有的仓库权限。** 建议将账号权限限制在迁移项目内。若集群只允许拉取，请为两个镜像分别指定已有的只读 Secret，可以填相同名称。

```bash
./kube-migrate-linux-amd64 images push --config migration.yaml
./kube-migrate-linux-amd64 node plan -n app \
  --source worker-old --target worker-new --config migration.yaml
```

推送命令将交付包中的 `busybox:1.36.1` 和 `kube-migrate-mover:v0.4.0` 发布为 Linux AMD64 和 ARM64 双架构镜像。上传前检查两个标签，跳过摘要相同的标签，发现摘要冲突则停止。上传后回读标签并核对摘要。业务容器和 init 容器继续使用原有地址和凭据。详见[离线交付指南](docs/advanced-usage.zh-CN.md#内网仓库和拉取凭据)。

### 完整默认配置

可以直接复制下面的内容，也可以使用发布包中的 [examples/migration.yaml](examples/migration.yaml)。两份配置的有效值与 `config print defaults` 一致。

```yaml
# 迁移范围。node plan 未指定命名空间时，默认排除 kube-system
namespaces: []
excludeNamespaces: [kube-system]

# 内网仓库可填写 registry.example.com/migration
registry:
  repository: ""
  insecureSkipVerify: false
  # 匿名访问使用 null。Docker 登录用 auth: {dockerConfig: true}，账号密码用下方配置。
  auth: null
  # auth:
  #   username: kube-migrate
  #   password: "replace-with-registry-password"

# 仅 node plan 使用。留空时通过 PVC 扫描
nodes:
  hostPath: ""
  # overrides:
  #   worker-01: {hostPath: /mnt/local-path}
  #   worker-02: {hostPath: /data/k3s/storage}

# 在线预同步。容量和条目数同时低于下限时跳过，停写后再复制
precopy:
  enabled: true
  rounds: 1
  threshold: 0s          # 完成指定轮数即可，不要求单轮在指定时长内结束
  minBytes: 2Gi
  minFiles: 20000
rsyncBandwidthLimit: 262144  # 每路 256 MiB/s，单位 KiB/s，停写后不限速
rsyncCompress: false
verificationMode: auto      # 可选 auto、strict、fast

# 目标节点的预留容量
reserve:
  cpu: 200m
  memory: 256Mi
  pods: 2

# 临时辅助 Pod 的镜像和资源
helper:
  image: docker.io/library/busybox:1.36.1
  pullSecret: ""
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}

# 复制数据的 mover 镜像和源端、目标端资源
mover:
  image: docker.io/hardys99/kube-migrate-mover:v0.4.0
  pullSecret: ""
  sourceResources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 512Mi}
  targetResources:
    requests: {cpu: 100m, memory: 256Mi}
    limits: {cpu: "1", memory: 2Gi}

# 可选的业务 HTTP 健康检查。留空时仍检查 Pod Ready
healthChecks: []
```

### 为不同节点指定目录

仅在 `node plan` 需要直接挂载本地 PV 目录时设置 `nodes.hostPath`。假设源节点 `worker-old` 使用 K3s 的存储目录，目标节点 `worker-new` 把数据放在另一块磁盘上。将上面已有的 `nodes` 段替换为以下内容。

```yaml
nodes:
  hostPath: /var/lib/rancher/k3s/storage
  overrides:
    worker-new:
      hostPath: /mnt/local-path
```

| 节点 | 生效的 PV 根目录 | 配置来源 |
| --- | --- | --- |
| `worker-old` | `/var/lib/rancher/k3s/storage` | 继承 `nodes.hostPath` |
| `worker-new` | `/mnt/local-path` | 使用 `nodes.overrides.worker-new.hostPath` |

- 两端目录相同时，省略 `overrides`。覆盖项按 `kubectl get nodes` 第一列的节点名（`metadata.name`）精确匹配。IP 和 hostname 标签不参与匹配。
- 填写由管理员维护的绝对目录，避免使用符号链接。禁止填写 `/` 或含 `..` 的路径。PV 目录必须位于对应根目录之下，否则迁移会停止。
- 扫描 Pod 只读挂载对应卷的具体目录。例如目标 PV 路径为 `/mnt/local-path/pvc-123`，扫描 Pod 只能看到该卷的内容。此设置不会修改 StorageClass 的供给目录，复制阶段仍通过 PVC 读写数据。
- 若命名空间禁止 `hostPath`，保留 `hostPath: ""` 并省略 `overrides`。`pod plan` 始终通过 PVC 扫描，不使用节点目录设置。

## 默认行为与安全边界

- **在线预同步**默认执行 1 轮，每路限速 `256 MiB/s`，停写后的最终同步不限速。首轮期间改写量大时，可在 `plan` 中指定 `--precopy-rounds 2`，减少停写后需要补传的数据。`node` 和 `pod` 默认跳过小于 2 GiB 且少于 20,000 条目的卷。
- **两档停写校验（`--verification-mode auto`）**：
  - 总 PVC 申请容量 `<= 10 GiB` 自动选 **`strict`**（停写后全量内容 SHA-256 摘要校验）；
  - 超过 `10 GiB` 自动选 **`fast`**（基于 `dev + inode + size + mtime(ns) + ctime(ns)` 的快速元数据守卫过滤同步 + 结构元数据比对；任一安全前提不满足时自动回退全卷 `--checksum`）。
- **加密传输**：原生 mover（`v0.4.0`）使用一次性 Ed25519 CA 与双向 **mTLS 1.3（TCP 8730）** 承载只读 chroot rsync，镜像不含 OpenSSH。若命名空间启用了 NetworkPolicy，请放行目标 mover Pod 访问源 mover Service 的 **TCP 8730**。
- **原卷保留**：迁移完成后，旧 PV 保持 `Released / Retain` 不自动删除；源节点在切换期间临时 cordon，完成后恢复原调度状态。

## 支持范围

| 维度 | 支持内容 | 明确边界（不覆盖或阻止计划） |
| --- | --- | --- |
| 工作负载 | `node` 支持 StatefulSet（多副本逐实例）、无 PVC 或独占 PVC 的单副本 Deployment。`storage` 支持 Deployment、DaemonSet、StatefulSet | 共享 PVC、多副本 Deployment 共用数据卷、业务 Pod 直接挂载的 `hostPath`、静态 Pod、活动 Job、HPA、滚动更新中的控制器 |
| 数据卷 | `node`：`rancher.io/local-path` 延迟绑定 RWO Filesystem PVC；`storage`：支持动态供给的任意 CSI StorageClass | 原始块设备（Block）；卷内存在硬链接、用户 xattr / ACL、FIFO、socket 或设备文件时拒绝迁移 |
| 节点与权限 | 同集群、同架构、Ready 节点；支持标准 K8s 与 K3s（amd64 / arm64） | 跨集群容灾、x86 与 ARM 混迁、etcd / 控制面成员退役、数据库主从切换属于独立操作 |

完整支持条件、预检细节与配置自定义见 [高级操作与配置手册](docs/advanced-usage.zh-CN.md)。

## 源码构建

```bash
# 代码检查与单测
make check
go test -race -count=1 ./...

# 构建当前架构的开发版。运行迁移前先准备配套的 mover 和 BusyBox 镜像
go build -o bin/kube-migrate .

# 构建双架构离线镜像（BusyBox 和 kube-migrate-mover）与单文件发布包（需 Docker Buildx）
make images IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
make release VERSION=0.4.0 IMAGE_ARCHIVE_DIR=/opt/offline-tools/images
```

## 许可证

Copyright 2026 kube-migrate contributors.

本项目采用 [Apache License 2.0](LICENSE)。第三方依赖和随包分发的工具各自遵循其原有许可证。

## 致谢

感谢 [pv-migrate](https://github.com/utkuozdemir/pv-migrate) 的作者 [Utku Özdemir](https://github.com/utkuozdemir) 和所有贡献者。本项目早期使用 pv-migrate 在 Kubernetes PVC 之间复制数据。

感谢 [rsync](https://rsync.samba.org/) 的贡献者。`kube-migrate-mover` 现已内置于本项目，使用 rsync 复制数据，并通过 mTLS 加密传输。

感谢 [Kubernetes](https://kubernetes.io/) 社区提供工作负载编排能力，也感谢 [Rancher local-path-provisioner](https://github.com/rancher/local-path-provisioner) 社区提供本地卷动态供应能力。
