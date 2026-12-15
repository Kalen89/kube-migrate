# Usage guides

English | [简体中文](usage.zh-CN.md)

Choose a guide for your task.

- The [quickstart](../README.md) covers common commands and supported scenarios for `Pod → Pod`, `Node → Node`, and `SC → SC` migrations.
- [Migration configuration](../README.md#migration-configuration-file) includes the complete default YAML, commands for loading it, and an [example of setting the PV root directory per node](../README.md#set-per-node-directories).
- The [advanced usage and configuration guide](advanced-usage.md) covers how to customize each YAML configuration block, tune bandwidth and verification, deploy offline, resume from checkpoints, and troubleshoot. It includes 11 worked examples.
- The [architecture overview](architecture.md) takes 3–5 minutes to read and covers the technology stack, system layers, and the design of the three migration paths.
- [Implementation details and design trade-offs](design-details.md) covers mTLS transport, the proof that the metadata guard prevents torn reads, comparisons with other migration approaches, and a benchmark of a 50 GiB PostgreSQL workload on real hardware.

For details on specific operations and their limits, see the following guides.

- [Workload migration and recovery](workloads.md)
- [Migrating between StorageClasses](storage-class.md)
- [Precopy completion and cutover requirements](precopy.md)
- [Migration logs and results](logging.md)
