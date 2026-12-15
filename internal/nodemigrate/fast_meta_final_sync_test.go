package nodemigrate

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCopyVolumeClearsFastMetaAfterVerificationOnResume(t *testing.T) {
	for _, phase := range []string{phaseVerified, phaseSwitching, phaseSwitched, phaseStarting, phaseStarted, phasePrecopyReady} {
		t.Run(phase, func(t *testing.T) {
			e, w, _ := fixture(t)
			e.State.Options.StatePath = filepath.Join(t.TempDir(), "state")
			w.Volume.Phase = phase
			path := e.fastMetaPath(w)
			require.NoError(t, os.WriteFile(path, []byte("precopy metadata"), 0o600))
			e.cacheFastMeta(w, &filesystem.CleanMetaArtifact{})

			require.NoError(t, e.copyVolume(t.Context(), w))
			require.NoError(t, e.copyVolume(t.Context(), w))
			if phase == phasePrecopyReady {
				require.FileExists(t, path)
				require.Contains(t, e.fastMetaClean, fastMetaKey(w))
				return
			}
			require.NoFileExists(t, path)
			require.Empty(t, e.fastMetaClean)
		})
	}
}

func testFastMetaManifest(t *testing.T, device, start, dataCtimeNsec, stableCtimeNsec int64) string {
	t.Helper()
	var buffer bytes.Buffer
	out := gzip.NewWriter(&buffer)
	for _, record := range []string{
		`{"entry":{"path":"Lg==","type":16384,"mode":448,"ino":1}}`,
		fmt.Sprintf(`{"entry":{"path":"ZGF0YQ==","type":32768,"mode":384,"size":4,"ino":2,"mtimeSec":1,"ctimeSec":1,"ctimeNsec":%d}}`, dataCtimeNsec),
		fmt.Sprintf(`{"entry":{"path":"c3RhYmxl","type":32768,"mode":384,"size":5,"ino":3,"mtimeSec":1,"ctimeSec":1,"ctimeNsec":%d}}`, stableCtimeNsec),
		fmt.Sprintf(`{"footer":{"metaManifestVersion":%d,"device":%d,"entries":3,"bytes":9,"startedAtUnixNano":%d,"finishedAtUnixNano":%d}}`,
			filesystem.MetaManifestVersion, device, start, start+1),
	} {
		_, err := fmt.Fprintln(out, record)
		require.NoError(t, err)
	}
	require.NoError(t, out.Close())
	return buffer.String()
}

func TestFastMetaFinalSync(t *testing.T) {
	for _, tc := range []struct {
		name            string
		aligned         bool
		resume          bool
		sidecar         bool
		twoRounds       bool
		emptyFilter     bool
		onlineRollback  bool
		stoppedRollback bool
		retry           bool
		wantFinalScans  bool
		wantFinalFlag   string
		wantFallback    string
	}{
		{name: "filtered final sync", wantFinalScans: true, wantFinalFlag: "--manifest-excludes"},
		{name: "already aligned", aligned: true, wantFinalScans: true},
		{name: "resume without metadata", resume: true, wantFinalFlag: "--checksum",
			wantFallback: "缺少有效的预同步元数据证据"},
		{name: "resume from sidecar", sidecar: true, resume: true, wantFinalScans: true, wantFinalFlag: "--manifest-excludes"},
		{name: "second round promotes with saved evidence", sidecar: true, twoRounds: true, wantFinalScans: true},
		{name: "second round forces updates with empty filter", sidecar: true, twoRounds: true, emptyFilter: true, wantFinalScans: true},
		{name: "clock rollback during precopy", onlineRollback: true, wantFinalFlag: "--checksum",
			wantFallback: "clock moved backwards between online metadata manifests"},
		{name: "clock rollback after precopy", stoppedRollback: true, wantFinalScans: true, wantFinalFlag: "--checksum",
			wantFallback: "clock moved backwards after online precopy"},
		{name: "final sync retry", sidecar: true, retry: true, wantFinalFlag: "--checksum",
			wantFallback: "卷已开始最终复制、清理或重试"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			e, w := instanceFixture(t)
			e.State.Options.VerificationMode = "fast"
			if tc.sidecar {
				e.State.Options.StatePath = filepath.Join(t.TempDir(), "state.json")
			}
			rounds := 1
			if tc.twoRounds {
				rounds = 2
			}
			e.State.Options.PrecopyRounds = rounds
			e.UseNativeCopier()
			v := w.Volumes[0]
			view := volumeView(w, v)
			// The other PVC in the fixture has already completed its precopy policy.
			w.Volumes[1].PrecopySkipped, w.Volumes[1].Phase = true, phasePrecopyReady

			const firstStart = int64(10 * time.Second)
			afterStart, stoppedStart := firstStart+2, firstStart+8
			if tc.onlineRollback {
				afterStart = firstStart
			}
			if tc.stoppedRollback {
				stoppedStart = firstStart + 2
			}
			var dataCtimeNsec, stableCtimeNsec int64
			if !tc.aligned {
				dataCtimeNsec = 1 // A same-size rewrite during Round 1 changed ctime only.
			}
			if tc.emptyFilter {
				stableCtimeNsec = 1
			}
			before := testFastMetaManifest(t, 1, firstStart, 0, 0)
			after := testFastMetaManifest(t, 1, afterStart, dataCtimeNsec, stableCtimeNsec)
			secondBefore := testFastMetaManifest(t, 1, firstStart+4, dataCtimeNsec, stableCtimeNsec)
			secondAfter := testFastMetaManifest(t, 1, firstStart+6, dataCtimeNsec, stableCtimeNsec)
			source := testFastMetaManifest(t, 1, stoppedStart, dataCtimeNsec, stableCtimeNsec)
			target := testFastMetaManifest(t, 2, firstStart, 0, 0)
			tree := Digest{SHA256: strings.Repeat("a", 64), Entries: 3, Bytes: 9}
			treeOutput, err := json.Marshal(diskSummary{Version: filesystem.Version, Digest: tree})
			require.NoError(t, err)

			var trace []string
			var traceMu sync.Mutex
			record := func(event string) {
				traceMu.Lock()
				defer traceMu.Unlock()
				trace = append(trace, event)
			}
			var logs bytes.Buffer
			e.Output = &logs
			var finalScans atomic.Int32
			bothFinalScans := make(chan struct{})
			sourceHost, targetHost := e.State.Source.Name, e.State.Target.Name
			base := e.Hosts
			var onlineScans int
			host := hostFunc(func(ctx context.Context, h Host, cmd string) (string, error) {
				switch {
				case strings.HasSuffix(cmd, "--mode 'meta-manifest'"):
					if h.Name != sourceHost || w.Phase == phaseStopped {
						return "", fmt.Errorf("unexpected online metadata scan on %s in phase %s", h.Name, w.Phase)
					}
					onlineScans++
					switch onlineScans {
					case 1:
						record("meta before precopy")
						return before, nil
					case 2:
						record("meta after precopy")
						return after, nil
					case 3:
						record("meta before second precopy")
						return secondBefore, nil
					case 4:
						record("meta after second precopy")
						return secondAfter, nil
					}
					return "", fmt.Errorf("unexpected online scan %d", onlineScans)
				case strings.HasSuffix(cmd, "--mode 'final-meta-manifest'"):
					if v.Phase != phaseStopped || !tc.wantFinalScans {
						return "", fmt.Errorf("unexpected final metadata scan on %s in phase %s", h.Name, v.Phase)
					}
					record("final meta " + h.Name)
					// A sequential implementation cannot complete either scan.
					if finalScans.Add(1) == 2 {
						close(bothFinalScans)
					}
					select {
					case <-ctx.Done():
						return "", ctx.Err()
					case <-bothFinalScans:
					}
					if h.Name == sourceHost {
						return source, nil
					}
					return target, nil
				case strings.HasSuffix(cmd, "--mode 'tree'"):
					record("tree " + h.Name)
					return string(treeOutput), nil
				case strings.HasSuffix(cmd, "--mode 'digest'"), strings.HasSuffix(cmd, "--mode 'final-manifest'"):
					return "", fmt.Errorf("unexpected content scan in fast mode: %s", cmd)
				default:
					return testRun(base, ctx, h, cmd)
				}
			})
			e.Hosts = host
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					pod, ok := obj.(*corev1.Pod)
					if !ok || pod.Labels[nativeRoleLabel] != "target" {
						return c.Create(ctx, obj, opts...)
					}
					command := pod.Spec.Containers[0].Command
					var secret corev1.Secret
					require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: v.CopyAttempt.SecretName}, &secret))
					if v.Phase == phasePrecopying {
						record("precopy")
						require.Contains(t, command, "--allow-vanished")
						require.Contains(t, command, "--delete")
						require.NotContains(t, command, "--fsync")
						require.NotContains(t, command, "--checksum")
						if len(v.Precopy.Rounds) == 0 {
							require.Contains(t, command, "--whole-file")
						} else {
							require.NotContains(t, command, "--whole-file")
						}
						if tc.twoRounds && len(v.Precopy.Rounds) == 1 {
							require.Contains(t, command, "--manifest-excludes")
							require.Contains(t, secret.Data, moverproto.ManifestExcludeKey)
							if tc.emptyFilter {
								require.Empty(t, secret.Data[moverproto.ManifestExcludeKey])
							} else {
								require.Equal(t, []byte("/stable\x00"), secret.Data[moverproto.ManifestExcludeKey])
							}
						} else {
							require.NotContains(t, command, "--manifest-excludes")
							require.NotContains(t, secret.Data, moverproto.ManifestExcludeKey)
						}
					} else {
						record("final copy")
						require.Equal(t, phaseCopying, v.Phase)
						require.NotEmpty(t, tc.wantFinalFlag, "already aligned volumes must skip rsync")
						require.Contains(t, command, tc.wantFinalFlag)
						if tc.wantFinalFlag == "--manifest-excludes" {
							require.NotContains(t, command, "--checksum")
							require.Equal(t, []byte("/stable\x00"), secret.Data[moverproto.ManifestExcludeKey])
						} else {
							require.NotContains(t, command, "--manifest-excludes")
							require.NotContains(t, secret.Data, moverproto.ManifestExcludeKey)
						}
					}
					if err := c.Create(ctx, pod, opts...); err != nil {
						return err
					}
					pod.Status.Phase = corev1.PodSucceeded
					return c.Status().Update(ctx, pod)
				},
			})

			require.NoError(t, e.RunPrecopyRounds(ctx, view, func(context.Context) error {
				if tc.twoRounds && len(v.Precopy.Rounds) == 1 {
					require.FileExists(t, e.fastMetaPath(view))
					e.fastMetaClean = nil
				}
				return nil
			}))
			wantPrecopyTrace := []string{"meta before precopy", "precopy", "meta after precopy"}
			if tc.twoRounds {
				wantPrecopyTrace = append(wantPrecopyTrace, "meta before second precopy", "precopy", "meta after second precopy")
			}
			require.Equal(t, wantPrecopyTrace, trace)
			require.Equal(t, phasePrecopyReady, v.Phase)
			require.Len(t, v.Precopy.Rounds, rounds)
			cached := e.fastMetaClean[fastMetaKey(view)]
			if tc.onlineRollback {
				require.Nil(t, cached)
			} else {
				require.NotNil(t, cached)
				require.Contains(t, cached.Clean.Entries, "stable")
				if tc.aligned || tc.twoRounds {
					require.Len(t, cached.Clean.Entries, 2)
				} else {
					require.Len(t, cached.Clean.Entries, 1)
					require.Equal(t, uint64(5), cached.Clean.Bytes)
				}
				if tc.sidecar {
					hash := sha256.Sum256([]byte(fastMetaKey(view)))
					path := fmt.Sprintf("%s.fast-meta.%x.gz", e.State.Options.StatePath, hash[:8])
					persisted, err := filesystem.LoadCleanMetaArtifact(path)
					require.NoError(t, err)
					require.Equal(t, cached, persisted)
				}
			}
			require.NoError(t, e.stopInstance(ctx, w))
			require.Equal(t, phaseStopped, w.Phase)
			view = volumeView(w, v)
			v.Phase = phaseStopped
			if tc.resume {
				e.fastMetaClean = nil // A new process keeps the precopy checkpoint without the in-memory evidence.
			}
			if tc.retry {
				v.Phase, v.CopySucceeded, v.FinalSyncRetry = phaseCopied, true, true
				v.SourceTree = &tree
				v.TargetTree = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 5}
				e.Save = func(*State) error {
					// retryFinalSync checkpoints the reset before preparing a new copy.
					if v.Phase == phaseCopying && v.CopyAttempt == nil {
						require.Empty(t, e.fastMetaClean)
						require.NoFileExists(t, e.fastMetaPath(view))
						require.False(t, v.FinalSyncRetry)
						require.Nil(t, v.SourceTree)
						require.Nil(t, v.TargetTree)
					}
					return nil
				}
			}

			require.NoError(t, e.copyVolume(ctx, view))
			require.Equal(t, phaseVerified, v.Phase)
			require.True(t, v.CopySucceeded)
			require.True(t, verifiedRecord(e.State, v))
			require.Equal(t, &tree, v.SourceTree)
			require.Equal(t, &tree, v.TargetTree)
			require.Nil(t, v.SourceDigest)
			require.Nil(t, v.TargetDigest)
			require.Empty(t, e.fastMetaClean)
			if tc.sidecar {
				require.NoFileExists(t, e.fastMetaPath(view))
			}
			if tc.wantFallback != "" {
				require.Contains(t, logs.String(), tc.wantFallback)
			}

			events := trace[len(wantPrecopyTrace):]
			if tc.wantFinalScans {
				require.GreaterOrEqual(t, len(events), 2)
				require.ElementsMatch(t, []string{"final meta " + sourceHost, "final meta " + targetHost}, events[:2])
				events = events[2:]
			}
			if tc.wantFinalFlag != "" {
				require.NotEmpty(t, events)
				require.Equal(t, "final copy", events[0])
				events = events[1:]
			}
			require.ElementsMatch(t, []string{"tree " + sourceHost, "tree " + targetHost}, events)
		})
	}
}

func TestLoadFastMetaDiscardsStaleAndCorruptSidecars(t *testing.T) {
	e, w := instanceFixture(t)
	view := volumeView(w, w.Volumes[0])
	v := view.Volume
	e.State.Options.StatePath = filepath.Join(t.TempDir(), "state.json")
	path := e.fastMetaPath(view)
	valid := filesystem.CleanMetaArtifact{
		Version: filesystem.MetaManifestVersion, OperationID: e.State.ID,
		Namespace: w.Namespace, PVCName: v.PVC.Name, PVCUID: string(v.PVC.UID),
		SourcePVUID: string(v.PV.UID), TargetPVUID: string(v.TargetPV.UID),
		Clean: &filesystem.CleanMetaSet{Device: 1, AfterFinishedUnixNano: 1},
	}
	for _, tc := range []struct {
		name   string
		change func(*filesystem.CleanMetaArtifact)
	}{
		{name: "corrupt"},
		{name: "operation ID", change: func(a *filesystem.CleanMetaArtifact) { a.OperationID += "-old" }},
		{name: "namespace", change: func(a *filesystem.CleanMetaArtifact) { a.Namespace += "-old" }},
		{name: "PVC name", change: func(a *filesystem.CleanMetaArtifact) { a.PVCName += "-old" }},
		{name: "PVC UID", change: func(a *filesystem.CleanMetaArtifact) { a.PVCUID += "-old" }},
		{name: "source PV UID", change: func(a *filesystem.CleanMetaArtifact) { a.SourcePVUID += "-old" }},
		{name: "target PV UID", change: func(a *filesystem.CleanMetaArtifact) { a.TargetPVUID += "-old" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.change == nil {
				require.NoError(t, os.WriteFile(path, []byte("truncated"), 0o600))
			} else {
				stale := valid
				tc.change(&stale)
				require.NoError(t, filesystem.SaveCleanMetaArtifact(path, stale))
			}
			require.Nil(t, e.loadFastMeta(view))
			require.NoFileExists(t, path)
		})
	}
}

func TestFastMetaManifestReaderSupportsVolumesWithoutHostPaths(t *testing.T) {
	ctx := t.Context()
	e, w := instanceFixture(t)
	e.State.Options.VerificationMode = "fast"
	e.UseNativeCopier()
	v := w.Volumes[0]
	view := volumeView(w, v)
	const start = int64(10 * time.Second)
	online := testFastMetaManifest(t, 1, start+2, 0, 0)
	source := testFastMetaManifest(t, 1, start+4, 0, 0)
	target := testFastMetaManifest(t, 2, start, 0, 0)
	var calls atomic.Int32
	e.MetaManifestReader = func(_ context.Context, got *Workload, side, mode string) (string, error) {
		calls.Add(1)
		if got.Volume != v {
			return "", fmt.Errorf("unexpected volume for %s %s", side, mode)
		}
		switch {
		case mode == "meta-manifest" && side == "source":
			return online, nil
		case mode == "final-meta-manifest" && side == "source":
			return source, nil
		case mode == "final-meta-manifest" && side == "target":
			return target, nil
		default:
			return "", fmt.Errorf("unexpected read for %s %s", side, mode)
		}
	}
	v.Precopy = &PrecopyProgress{Ready: true}
	v.Phase = phasePrecopyReady
	w.Volumes[1].PrecopySkipped, w.Volumes[1].Phase = true, phasePrecopyReady
	require.NoError(t, e.stopInstance(ctx, w))
	v.Phase = phaseStopped
	v.PV.Spec.PersistentVolumeSource = corev1.PersistentVolumeSource{}
	v.TargetPV.Spec.PersistentVolumeSource = corev1.PersistentVolumeSource{}
	// The storage engine has no host paths in either its snapshot or its live PVs.
	for _, pv := range []*corev1.PersistentVolume{&v.PV, v.TargetPV} {
		var live corev1.PersistentVolume
		require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(pv), &live))
		live.Spec.PersistentVolumeSource = pv.Spec.PersistentVolumeSource
		require.NoError(t, e.Client.Update(ctx, &live))
	}

	var logs bytes.Buffer
	e.Output = &logs
	e.State.Options.StatePath = filepath.Join(t.TempDir(), "missing-dir", "state.json")
	e.recordFastMeta(ctx, view, nil, testFastMetaManifest(t, 1, start, 0, 0))
	require.Contains(t, logs.String(), "保存预同步元数据旁路文件失败")
	plan, err := e.PrepareFastMetaFinalSync(ctx, view)
	require.NoError(t, err)
	require.NotNil(t, plan)
	require.True(t, plan.AlreadyAligned)
	require.Equal(t, int32(3), calls.Load())
}
