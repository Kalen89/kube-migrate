# Precopy completion and cutover requirements

English | [简体中文](precopy.zh-CN.md)

This guide defines when a `pre-copy` round succeeds, when precopy is complete, and when cutover can proceed for supported local-path data volumes. For an instance with multiple PVCs, every volume must pass verification before cutover. The online copy reduces the amount of data to copy during downtime. Starting the database from that copy requires the final sync and verification.

## Three completion milestones

| State | Requirements | What can happen next |
| --- | --- | --- |
| Round succeeded | The target mover Pod exits successfully, copy helpers release the volumes, the relevant checks pass, and the checkpoint is saved | Run another round or check whether the precopy policy has been satisfied |
| Precopy complete (`ready=true`) | The configured number of rounds succeeds, or one round meets the explicit duration threshold | Recheck the source instance and volumes, then run the checks before stopping writes |
| Final copy verified | The source writer has exited, the sync after writes stop and the removal of extra files are complete, and the source and target digests match for content in `strict` mode or structure in `fast` mode | Rebind PVCs and PVs and restore the service |

`ready=true` marks completion of the precopy policy. Cutover still requires the source and target to match after final sync and verification. The migration command requires `--allow-downtime`. Stopping writes and verifying the final copy are required even when precopy is disabled.

## When the source PV keeps receiving writes

Files that rsync has already scanned can change again before the round finishes. A successful rsync exit records completion of that round, even if some data changed during the copy. Database consistency remains unverified while writes continue.

The default is 1 online precopy round. If many files change during the first round, set `--precopy-rounds 2` in the plan so the second round can copy the changes while the workload is still running. On volumes with sustained heavy writes, more files may change during the second round. Use the measured amount of data copied after writes stop to decide whether to add rounds.

Once writes stop, the tool syncs additions, modifications, deletions, renames, and truncations using the selected verification mode. A final sync or verification failure blocks cutover.

If ongoing writes keep the delta large, a policy based on the number of rounds can still proceed to write shutdown when downtime is authorized. The downtime may be longer. Set an explicit duration threshold if you need tighter control. Total downtime can exceed any precopy threshold because it includes application exit, the final scan, sync, verification after writes stop, mounting, startup, and recovery.

## Default policy based on successful rounds

```yaml
precopy:
  enabled: true
  rounds: 1
  threshold: 0s
```

On each `apply` or `resume`, the tool completes the configured number of successful rounds for volumes still accepting writes before running the checks to stop them. Online precopy defaults to a per-stream limit of 256 MiB/s. The final sync after writes stop runs without a bandwidth limit. Only successful rounds count.

## Optional policy with an explicit duration threshold

```yaml
precopy:
  enabled: true
  rounds: 2
  threshold: 45s
```

In this example, each run tries at most 2 rounds. Precopy completes when a successful round spends at most 45 seconds syncing. The configuration sets the 45-second threshold for this migration.

Logs and reports record the following fields.

- `elapsed` / `elapsedMillis` measure the full round, including creation, scheduling, sync, cleanup, and waiting for the volumes to be released.
- `sync` / `syncMillis` measure the rsync runtime reported by the target mover for the round, including scanning, connecting, and transferring data.
- `setupCleanup` is the round time minus the sync time and includes scheduling, cleanup, and time spent waiting for orchestration.
- `ready` shows whether the current precopy policy is complete.
- `thresholdMet` indicates in the logs whether the round met the explicit duration threshold. The checkpoint records `ready` and the timing for each round.

When reliable container timings are unavailable, for example because the Pod has been cleaned up, there were multiple attempts, or its status is missing, the tool records the duration as unknown. An unknown duration cannot meet the threshold or count as zero. If all rounds finish without meeting the explicit threshold, the tool leaves the source service running, keeps the checkpoint, and stops before the next batch of work. Use `resume` to continue.

## Rechecks before stopping writes and before cutover

After the precopy policy is complete, the tool rechecks the original source Pod's UID, Ready condition, and node, confirms that the other replicas are healthy, and checks for changes to the controller. It also checks that the temporary target volume belongs to the migration, the helper Pods have released the volume, and no workload is using it. If any check fails, writes continue on the source.

After stopping writes, the tool must prevent the controller from recreating the source instance and confirm that the actual writer has exited. Deleting the Kubernetes Pod object alone cannot prove that the process has exited. If the source node is unreachable or exit cannot be established, cutover is blocked. If the final sync or verification fails, keep the checkpoint while resolving the issue. The target service stays stopped.

A mismatch at final verification, whether in the `strict` content digests or the `fast` structure comparison, is recorded as a recoverable failure. After resolving the cause, `resume` reruns the final sync and verification for the original migration only if the source is still stopped, every volume retains its original binding, no additional consumers have appeared, and rebinding and startup have yet to begin. After cutover or any potential target writes, the tool blocks copying over target data again or automatically rolling back to the old data.

### Verification modes (`verificationMode`)

Verification modes have different costs after writes stop. During `plan`, the tool resolves the mode to a concrete value and saves it in the checkpoint. Both `resume` and `status` use that recorded mode.

- `strict` does a full-volume checksum sync after writes stop, then reads the full contents of both volumes in parallel and compares SHA-256 digests, entry counts, and total bytes. On shared storage, these reads may compete for bandwidth.
- `fast` builds a metadata guard during online precopy and promotes files confirmed to be unchanged based on `dev + inode + size + mode + uid + gid + mtime(ns) + ctime(ns)`. Once writes stop, the tool excludes those files when it can and runs `--ignore-times --delete --numeric-ids --fsync` only on active or changed files. If any required safety check fails, it automatically falls back to full-volume `--checksum --fsync`. It then uses `stat` on both volumes, without reading file contents, to compare structure digests covering paths, ownership, permissions, sizes, symlink targets, and added or removed entries. On the target side, the check reads the temporary PV's actual path. If rsync wrote to the wrong location, the structure mismatch blocks cutover. The image must include rsync ≥ 3.2.0 to use `--fsync`. The native `kube-migrate-mover:v0.4.0` image meets this minimum, and replacement images must meet it too.
- `auto` (the default) selects the mode at plan time using the sum of all PVC capacity requests. It chooses `strict` at or below 10 GiB and `fast` above 10 GiB. This threshold is fixed.

## Interruptions, recovery, and concurrency

- If precopy fails, is canceled, or the source identity changes, the round does not count as successful. The volume stays in the precopy stage.
- If precopy completes but execution is interrupted before writes stop, `resume` reruns precopy as long as the original Pod has the same UID, is Ready, and has no deletion timestamp. This applies even if the instance checkpoint has already advanced to preparation or write shutdown, or if a PDB denied the eviction. The previous duration result may be stale.
- For volumes that have entered write shutdown, resume the final sync from the original checkpoint. The source Pod can stay offline.
- The tool currently processes instances serially. If a volume fails, it keeps the current instance's state and protections in place and stops before the next instance. Every volume in the instance must pass verification before rebinding starts.
- Resume accepts checkpoints from the current version only. Use the version that created the migration to finish a task from another version.
- Once the target service accepts new writes, the old source data is stale. Automatic rollback directly to the old copy is blocked.
