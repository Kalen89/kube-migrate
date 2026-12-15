# 详细操作指南

[English](usage.md) | 简体中文

按操作场景查阅以下手册。

- [快速入门手册](../README.zh-CN.md) 介绍 `Pod → Pod`、`Node → Node`、`SC → SC` 常用命令与支持范围。
- [迁移配置文件](../README.zh-CN.md#迁移配置文件) 包含完整默认 YAML、加载命令和[按节点设置 PV 根目录的示例](../README.zh-CN.md#为不同节点指定目录)。
- [高级操作与配置手册](advanced-usage.zh-CN.md)：完整 YAML 配置块自定义、限速与校验调优、离线交付、断点续跑、11 个实战案例与故障排查。
- [架构总览](architecture.zh-CN.md)：3–5 分钟了解技术栈、系统分层与三条迁移路径的核心框架。
- [技术实现细节与设计总结](design-details.zh-CN.md)：mTLS 传输、元数据守卫防撕裂证明、架构取舍总结、业界方案对比与 50 GiB PostgreSQL 实机压测案例。

其他细分边界说明：

- [业务迁移与恢复边界](workloads.zh-CN.md)
- [跨 StorageClass 迁移说明](storage-class.zh-CN.md)
- [预同步成功与最终切换条件](precopy.zh-CN.md)
- [迁移日志与结果清单](logging.zh-CN.md)
