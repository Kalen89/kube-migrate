# 三条迁移路径的 E2E 快速验证

[English](e2e.md) | 简体中文

在测试集群中运行一次 `kube-migrate-e2e`，依次验证单 Pod、按节点批量迁移和跨 StorageClass 迁移。测试直接调用待验收的 `kube-migrate` 发布程序，每条路径都执行 `plan → apply → verify`，再独立比对卷绑定和数据。

> **只在允许临时停写和调整调度的测试集群运行。** 测试会创建独立命名空间，自动对选中的测试实例传入 `--allow-downtime`。迁移期间源节点会暂时禁止新 Pod 调度，集群内会建立临时准入保护。其他命名空间的业务不会被选中迁移。不要同时运行其他迁移任务。

## 在测试集群上运行

以下示例在 Linux AMD64 执行机上运行，源节点为 `worker-old`，目标节点为 `worker-new`。已有两个可执行文件时，直接进入它们所在的可写目录。只有源码时，按[构建测试程序](#构建测试程序)准备文件。

如果拿到的是独立验收包 `kube-migrate-e2e-linux-amd64.tar.gz`，先解压到新目录并核对两个程序的校验和。常规发布包不包含 E2E 程序。

```bash
RUN_DIR=$(mktemp -d ./km-check-XXXXXXXX)
tar -xzf kube-migrate-e2e-linux-amd64.tar.gz -C "$RUN_DIR"
cd "$RUN_DIR"
sha256sum -c SHA256SUMS
```

确认两个文件均显示 `OK` 后，运行以下命令。

```bash
./kube-migrate-e2e-linux-amd64 \
  -kubeconfig /etc/rancher/k3s/k3s.yaml \
  -source worker-old \
  -target worker-new \
  -host-path /var/lib/rancher/k3s/storage
```

默认使用当前目录的 `./kube-migrate-linux-amd64`。如果主程序名不同，追加 `-binary ./kube-migrate`。执行机无需安装 Go，无需登录两个工作节点。

**判断结果**时，查看进程退出码和下面的输出标记。四项都出现且退出码为 0 才算通过。任何一步失败都会停止后续测试。

| 输出标记 | 通过条件 |
| --- | --- |
| `PASS pod` | 只有 `single-0` 迁到 `worker-new`，两个批量实例仍在 `worker-old`，Pod 和卷身份未变 |
| `PASS node` | `batch-a-0` 和 `batch-b-0` 都迁到 `worker-new`，`single-0` 保持不变 |
| `PASS storage` | `single` 的 StatefulSet 卷模板、PVC 和 PV 都改用目标存储类，两个批量实例保持不变 |
| `PASS cleanup` | 临时命名空间和 7 个测试 PV 已消失，程序创建的临时存储类已请求删除 |

测试创建 3 个单副本 StatefulSet，各申请 1 GiB 卷。确认 PVC 和动态供给的 PV 属于本轮测试后，在同一节点启动临时 Pod，首次写入 4 MiB 随机数据。后续检查只读挂载卷，从 Pod 日志获取 SHA-256，无需 `pods/exec`。Pod 和 Node 阶段强制小卷走在线预同步。每次迁移前先核对计划范围，迁移后检查节点可调度、Pod Ready、原 PVC 名称、更新后的 Pod、PVC 和 PV 的 UID，以及所有 3 份文件的 SHA-256。Storage 阶段由存储后端和调度器决定最终节点。

## 构建测试程序

在源码仓库根目录执行。已有匹配的发布主程序时只需第一条命令。

```bash
make e2e BUILD_ARCH=amd64
make build BUILD_ARCH=amd64
```

- `make e2e` 只编译测试程序，不连接集群。普通 `go test ./...` 不会触发真实迁移。
- `make build` 需要在 `bin/images` 备好项目镜像归档，缺少时先按[项目构建流程](../README.zh-CN.md)准备。该命令输出 `bin/kube-migrate`，使用该文件时加上 `-binary ./kube-migrate`。使用发布文件 `bin/kube-migrate-linux-amd64` 时无需指定 `-binary`。
- 将 `bin/kube-migrate-e2e-linux-amd64` 和待测主程序放入执行机同一目录。ARM64 执行机将构建和运行命令中的 `amd64` 换成 `arm64`。用 `./kube-migrate-e2e-linux-amd64 -help` 查看参数。

## 换用其他测试环境

- `-kubeconfig` 必须显式指定单个文件，使用其中的当前上下文。需要创建、检查和回收测试资源以及执行迁移所需的集群权限，包括读取 Pod 日志、驱逐、临时准入保护、修改节点调度和 PV 回收策略。
- `-source` 和 `-target` 填两个不同的 Kubernetes Node 名称。节点须为同架构 Linux，Ready 且可调度，能拉取或已缓存项目默认的 BusyBox 和 mover 镜像。
- 源存储类须为 `local-path`，使用 `rancher.io/local-path`、`WaitForFirstConsumer` 和 `Delete` 回收策略。请为 3 个源卷和 4 个新卷预留容量。
- `-host-path` 只用于 Node 模式的只读扫描，填两端本地 PV 所在的共同父目录。省略时通过 PVC 扫描。Pod 模式始终通过 PVC 扫描。
- 只有一个存储类时，默认创建一个临时存储类，沿用 `local-path` 的供给器和参数。它能验证跨类复制、改绑和模板更新，**不覆盖不同 CSI 驱动间的兼容性**。要验证另一个存储后端，追加 `-to fast-storage`，替换为已有、支持动态供给且回收策略为 `Delete` 的其他存储类。测试不会删除这个已有存储类。

## 查看日志与处理失败

启动时会打印 `namespace=km-e2e-…` 和 `logs=…`。当前目录下同名的私有目录会保留每一步的日志和检查点。检查点可能含工作负载配置，请勿公开。以下示例用实际输出替换目录名，按失败阶段将 `node` 换为 `pod` 或 `storage`。

```bash
NS=km-e2e-123456789
MODE=node
KCFG=/etc/rancher/k3s/k3s.yaml
ls -l "$NS"
kubectl --kubeconfig "$KCFG" get nodes
kubectl --kubeconfig "$KCFG" -n "$NS" get sts,pod,pvc -o wide
kubectl --kubeconfig "$KCFG" -n "$NS" get events --sort-by=.lastTimestamp
```

若已生成检查点，可查看进度和失败步骤的日志。

```bash
./kube-migrate-linux-amd64 "$MODE" status --state "$NS/$MODE.json"
tail -n 50 "$NS/$MODE-apply.log"
```

- **创建或计划失败**时，先检查镜像、权限、节点、存储类和目录。缺少检查点时无需执行 `status`。
- **迁移中断**时，保留当前目录和集群现场。确认源节点调度状态及准入保护，按[恢复指南](advanced-usage.zh-CN.md)使用原版本和原检查点处理。重新运行 E2E 会新建命名空间，无法接续上一轮。
- **清理失败**时，按日志逐一核对 PV 名称、UID 和绑定关系。迁移会将卷改为 `Retain`，只删除命名空间可能留下数据。不要批量删除集群里的 `Released` 卷。成功路径只对本轮记录并通过身份校验的测试 PV 恢复 `Delete`，再由存储供给器回收。

全程超时为 30 分钟。此用例验证迁移流程和小文件内容，不能代替数据库一致性、持续写入、故障恢复或大卷性能测试。
