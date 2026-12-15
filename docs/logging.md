# Migration logs and results

English | [简体中文](logging.zh-CN.md)

During a migration, the terminal shows the current instance, stage, and what the tool is waiting for. The history records completed instances, warnings, and failures. A successful run prints a list of instances and PVCs, with one entry per instance and its volumes listed underneath.

## Choose a display mode

```bash
# Detect the terminal receiving progress output automatically (the default)
./kube-migrate-linux-amd64 node apply --allow-downtime --progress auto

# Append plain text for saving, reviewing, or pasting into an incident report
./kube-migrate-linux-amd64 node resume --allow-downtime --progress plain

# Show internal steps and tag output from each underlying tool with its source
./kube-migrate-linux-amd64 node resume --allow-downtime --verbose

# Use plain text automatically when redirecting both output streams
./kube-migrate-linux-amd64 node apply --allow-downtime 2>&1 | tee migration-console.txt
```

`--progress auto|plain|tty` and `--verbose` control output for the current invocation and are omitted from the checkpoint. The tool uses stderr, which receives the progress output, to decide whether it can update the display in place. It uses plain text for non-interactive output, when terminal dimensions are unavailable or unusable, or when the terminal is unsuitable for in-place updates. `NO_COLOR` disables color and leaves the text severity labels visible.

Progress and diagnostics go to stderr. With `--json`, stdout contains a single redacted JSON object. Its fields and internal phase values are independent of the human-readable display. `config print defaults` prints only the configuration.

## Interpret progress

- `INFO` records significant stage changes and completions. `WAIT` marks an ongoing wait, `WARN` calls attention to a condition, and `ERROR` records an error. Underlying tools can report errors that they later recover from. Check the final result and exit code to determine whether the command failed.
- Instance counts refer to individual Pod instances in the plan. An instance with multiple PVCs still counts once. The completed count measures instances, and remaining time can vary by instance.
- A successful precopy round confirms that copying and cleanup finished for that round. While the source is online, final consistency remains unverified. Before cutover, the tool must confirm that the source process exited, finish the final sync, and verify every volume.
- When the tool receives progress logs from the target mover, the terminal shows bytes copied, transfer rate, and percent complete for the round. Without progress logs, the display cannot establish whether the transfer has stalled.
- Online precopy displays the per-stream rsync bandwidth limit, which defaults to 262144 KiB/s (256 MiB/s) for new plans. A limit changed with `resume` applies only to newly started online copies. Copies after writes stop run without a bandwidth limit.
- The rsync container runtime includes connection setup, scanning, and transfer. The tool tracks command wait time, individual stage duration, and total task duration across invocations separately. Time spent paused by the operator is excluded from copy-helper cleanup time.
- `fast` uses a metadata guard to filter the sync, falls back to full-volume `--checksum` if the prerequisites fail, and then compares filesystem structure metadata. `strict` reads the source and target contents independently and compares their full digests. Health checks indicate whether extra HTTP probes are configured. The Pod's Ready condition alone leaves HTTP application health unverified.

## Failures and recovery

The failure output shows the cause, affected instance and stage, and locations of the log and report. If copying fails and the tool has received progress logs, it shows the latest progress update and when it was observed. The remote copy Pod may still be running after the local wait ends.

```bash
./kube-migrate-linux-amd64 node resume \
  --state /opt/node-migration/task-006/state.json --allow-downtime
```

After fixing the cause, continue with the original state file. Terminal logs have no effect on migration state, and volumes already switched keep their target bindings when a failure is displayed. Cleanup errors are reported separately within the error output. A failure returns a nonzero exit code.

## Detailed logs and read-only status

The existing `<state>.log` records internal steps, raw output from underlying tools, and troubleshooting fields such as `action=` and `stage=`. The log is append-only and contains no terminal color or in-place update control characters. Terminal output uses the operator's local time and includes the time zone. Detailed logs preserve full timestamps.

Log lines now start with severity and source prefixes, so adjust any scripts that match the old lines in full. Search keys such as `action=` and `stage=` are still available. Use `status --json` for scripts that consume task results. It retains the single-object format. Terminal output and detailed logs are plain text.

```bash
./kube-migrate-linux-amd64 node status --state /opt/node-migration/task-006/state.json
./kube-migrate-linux-amd64 node status --state /opt/node-migration/task-006/state.json --json
```

`status` reads only the local private checkpoint and shows its last update time. It makes no request to Kubernetes, so use live information to establish whether a migration process is still running or an instance is still healthy. The human-readable summary shows `started` as “Target ready” (`目标已就绪`) and `validated` as “Batch migration verified” (`整批迁移验证通过`). The JSON output and checkpoint retain the original phase values.

## Redacted progress report (`state.json.report.json`)

During a `pod` or `node` migration, the tool generates `<--state path>.report.json` alongside the checkpoint, defaulting to `.kube-migrate/state.json.report.json`. It has the same structure as `status --json`. The report is generated for observation only. Use the private checkpoint to resume.

### Comparison with `state.json`

| Aspect | `state.json` (private checkpoint) | `state.json.report.json` (progress report) |
| --- | --- | --- |
| Purpose | Authoritative transaction state for `apply`, `resume`, and `status` | Read-only progress summary for operators, scripts, or monitoring |
| Redaction | No. Includes complete Pod templates, environment variables, and kubeconfig paths | Yes. Omits `Options`, Pod templates, Secret and Env data, and other sensitive information |
| Write strategy | Writes synchronously when transaction fields change and uses `fsync` on the file and directory | Atomically replaces the report with `rename` from a temporary file without `fsync`. Changes only to the stage, timing, or update time refresh only the report |
| Commands | `pod` / `node` (`storage` uses `storage.json`) | Only `pod` / `node` produce it. `storage` currently produces no `.report.json` |

> A report refresh failure raises a warning. A failed write to the private checkpoint blocks further operations. The report may lag behind the checkpoint. `status` reads only the private checkpoint.

### Top-level fields

| Field | Type | Description |
| --- | --- | --- |
| `ID` | string | Migration task ID (16 hexadecimal digits, linked to helper resource labels) |
| `Source` / `Target` | string | Source and target node names |
| `Phase` | string | Overall phase (`planned` / `validated`) |
| `UpdatedAt` | RFC3339 | Last report refresh time (UTC) |
| `ActiveStage` | object / null | Current stage. Set to `null` when idle or finished |
| `Events` | array | Timeline of finished stages with durations (a list of `StageEvent` objects) |
| `Workloads` | array | Status, write shutdown and readiness timestamps, and PVC details for each instance |
| `Capacity` | object | Target node resource preflight results (`Required`, `Allocatable`, and related fields) |
| `Namespaces` / `pod` | array / string | Namespace scope. Single-Pod migrations include `pod` |
| `RsyncBandwidthLimit` | int64 | Online precopy bandwidth limit (KiB/s, with `0` for unlimited) |
| `Precopy` / `PrecopyRounds` / `PrecopyThreshold` | bool / int / int64 | Whether online precopy is enabled, the round budget, and the convergence threshold (nanoseconds) |
| `VerificationMode` | string | Verification mode recorded at plan time (`fast` or `strict`) |
| `targetLabelPatches` / `TargetLabelsApplied` | map / bool | Labels to add to the target node and whether they have been applied |
| `SourceRestored` | bool | Whether the source node's original scheduling policy has been restored |

### Stage records and per-instance volume fields

- **`ActiveStage` and `Events[]`** contain `stage` (stage name), `resource` (object identifier), `startedAt`, `finishedAt`, `status` (`running` / `succeeded` / `failed`), and `elapsedMillis` (duration in milliseconds). Common `stage` values include `image-prewarm`, `prepare-volume`, `disk-preflight`, `online-precopy`, `stop-writes`, `manifest-diff`, `final-sync`, `verify-tree`, `parallel-digests`, `switch-pvc`, `start-workload`, `wait-pod-ready`, `validate-workloads`, `health-before`, and `health-after`.
- **`Workloads[]`** records `Kind`, `Namespace`, `Name`, `instance` (Pod name), `Phase`, `EvictedAt`, `StoppedAt`, and `ReadyAt`, along with a `volumes` list. The downtime window is `ReadyAt - StoppedAt`.
- **`Workloads[].volumes[]`** contains the following fields.
  - `PVC` / `Phase` give the PVC name and volume phase (`planned` → `prepared` → `precopy-ready` → `stopped` → `verified` → `switched` → `started`).
  - `Source` / `Target` / `Match` hold the content digests for both sides and whether they match in `strict` mode or for volumes already fully synchronized.
  - `TreeSource` / `TreeTarget` / `TreeMatch` hold the structure metadata digests for both sides and whether they match in `fast` mode.
  - `precopy` records `ready` and the `rounds[]` list, which includes `startedAt`, `finishedAt`, `elapsedMillis`, and `syncMillis`.

### Common `jq` queries

```bash
# Show the active stage and the last update time
jq '{phase: .Phase, updatedAt: .UpdatedAt, active: .ActiveStage}' \
  .kube-migrate/state.json.report.json

# Export durations for key stages of write shutdown and cutover in milliseconds
jq -r '.Events[] | select(.status == "succeeded")
  | select(.stage | IN("stop-writes","manifest-diff","final-sync","verify-tree","parallel-digests","switch-pvc","start-workload","wait-pod-ready"))
  | [.resource, .stage, .elapsedMillis] | @tsv' \
  .kube-migrate/state.json.report.json

# Show online precopy rounds and verification results for each PVC
jq '.Workloads[] | {instance, stoppedAt: .StoppedAt, readyAt: .ReadyAt, volumes: [.volumes[] | {pvc: .PVC, phase: .Phase, match: .Match, treeMatch: .TreeMatch, rounds: .precopy.rounds}]}' \
  .kube-migrate/state.json.report.json
```
