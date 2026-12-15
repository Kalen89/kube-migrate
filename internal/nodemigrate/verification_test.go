package nodemigrate

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func clientObjectKey(namespace, name string) types.NamespacedName {
	return types.NamespacedName{Namespace: namespace, Name: name}
}

func requestState(sizes ...string) *State {
	s := testState()
	s.Options.VerificationMode = ""
	w := &Workload{Kind: "StatefulSet", Namespace: "app", Name: "db", Phase: phasePlanned}
	for _, size := range sizes {
		w.Volumes = append(w.Volumes, &Volume{PVC: corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "data-" + size, Namespace: "app"},
			Spec:       corev1.PersistentVolumeClaimSpec{Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)}}},
		}, Phase: phasePlanned})
	}
	s.Workloads = []*Workload{w}
	return s
}

func TestResolveVerificationModeBinsAutoByRequestedBytes(t *testing.T) {
	require.Equal(t, "strict", resolveVerificationMode(requestState("1Gi", "9Gi")))
	require.Equal(t, "strict", resolveVerificationMode(requestState("10Gi")))
	require.Equal(t, "fast", resolveVerificationMode(requestState("1Gi", "10Gi")))
	// 零申请按 0 计入，不改变其余卷的判断。
	require.Equal(t, "strict", resolveVerificationMode(requestState("1Gi", "0")))
	// 没有卷时 strict 成本为零，保留最强证明。
	empty := requestState()
	empty.Workloads[0].Volumes = nil
	require.Equal(t, "strict", resolveVerificationMode(empty))
}

func matchedRecord(mode string) *State {
	s := testState()
	s.Options.VerificationMode = mode
	d := &Digest{SHA256: strings.Repeat("a", 64), Entries: 2, Bytes: 8}
	v := &Volume{Phase: phaseVerified, SourceDigest: d, TargetDigest: d, SourceTree: d, TargetTree: d}
	// 报告只在实例存在时渲染卷列表，与真实检查点保持一致。
	w := &Workload{Kind: "StatefulSet", Namespace: "app", Name: "db", Phase: phaseVerified,
		Volumes: []*Volume{v}, Instance: &Instance{Pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "db-0", Namespace: "app"}}}}
	s.Workloads = []*Workload{w}
	return s
}

func mismatchedRecord(mode string) *Volume {
	s := matchedRecord(mode)
	v := s.Workloads[0].Volumes[0]
	v.TargetDigest = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 8}
	v.TargetTree = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 8}
	return v
}

func TestVerifiedRecordFollowsCheckpointTier(t *testing.T) {
	for _, mode := range []string{"fast", "strict"} {
		mismatch := mismatchedRecord(mode)
		s := matchedRecord(mode)
		v := s.Workloads[0].Volumes[0]
		if mode == "fast" {
			v.SourceDigest, v.TargetDigest = nil, nil
		} else {
			v.SourceTree, v.TargetTree = nil, nil
		}
		require.True(t, verifiedRecord(s, v), mode)
		require.False(t, retryMismatch(s, v), mode)
		require.False(t, verifiedRecord(s, mismatch), mode)
		require.True(t, retryMismatch(s, mismatch), mode)
	}

}

func TestValidateStateRejectsWrongRecordForTier(t *testing.T) {
	e, w, _ := fixture(t)
	e.State.Options.VerificationMode = "fast"
	record := &Digest{SHA256: strings.Repeat("a", 64), Entries: 2, Bytes: 8}
	w.Volume.Phase = phaseVerified
	w.Volume.SourceTree, w.Volume.TargetTree = record, record
	require.NoError(t, validateState(e.State))

	w.Volume.SourceTree, w.Volume.TargetTree = nil, nil
	require.ErrorContains(t, validateState(e.State), "校验档位")

	w.Volume.SourceDigest, w.Volume.TargetDigest = record, record
	require.ErrorContains(t, validateState(e.State), "校验档位")
	e.State.Options.VerificationMode = "strict"
	require.NoError(t, validateState(e.State))
	w.Volume.TargetDigest = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 8}
	require.ErrorContains(t, validateState(e.State), "校验档位")
	require.True(t, retryMismatch(e.State, w.Volume))

	e.State.Options.VerificationMode = ""
	require.ErrorContains(t, validateState(e.State), "校验档位")
}

func TestApplyFastTierRetriesOnTreeMismatchWithoutContentScans(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.VerificationMode = "fast"
	baseHosts := e.Hosts
	copies, contentScans := 0, 0
	e.Hosts = hostFunc(func(ctx context.Context, host Host, command string) (string, error) {
		if strings.Contains(command, "--mode 'digest'") {
			contentScans++
		}
		if strings.Contains(command, "--mode 'tree'") && host.Name == e.State.Target.Name && copies < 3 {
			return `{"version":2,"sha256":"` + strings.Repeat("b", 64) + `","entries":2,"bytes":8}`, nil
		}
		return testRun(baseHosts, ctx, host, command)
	})
	e.Copier = copierFunc(func(_ context.Context, _ *State, view *Workload) error {
		if view.Volume == w.Volumes[0] && view.Volume.Phase == phaseCopying {
			copies++
		}
		return nil
	})
	var checkpoint []byte
	e.Save = func(s *State) error {
		var err error
		checkpoint, err = json.Marshal(s)
		return err
	}
	for attempt := 1; attempt <= 2; attempt++ {
		require.ErrorContains(t, e.Apply(t.Context(), true), "结构不一致")
		require.Equal(t, attempt, copies)
		require.Zero(t, contentScans)
		require.True(t, w.Volumes[0].FinalSyncRetry)
		require.Nil(t, w.Volumes[0].SourceDigest)
		require.Nil(t, w.Volumes[0].TargetDigest)
		require.NoError(t, validateCopyRecoveryState(e.State, volumeView(w, w.Volumes[0])))
		var resumed State
		require.NoError(t, json.Unmarshal(checkpoint, &resumed))
		e.State, w = &resumed, resumed.Workloads[0]
	}
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, 3, copies)
	require.Zero(t, contentScans)
	require.False(t, w.Volumes[0].FinalSyncRetry)
	for _, v := range w.Volumes {
		require.Nil(t, v.SourceDigest)
		require.NotNil(t, v.SourceTree)
		require.Equal(t, *v.SourceTree, *v.TargetTree)
		require.Equal(t, phaseStarted, v.Phase)
	}
	require.NoError(t, validateState(e.State))
	require.NoError(t, e.Verify(t.Context()))
}

func TestPlanArchivesAutoVerificationMode(t *testing.T) {
	for _, tc := range []struct {
		name, request, flagMode, want string
	}{
		{"auto-small", "1Gi", "auto", "strict"},
		{"auto-large", "20Gi", "auto", "fast"},
		{"explicit", "20Gi", "strict", "strict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, cfg := fixture(t)
			cfg.VerificationMode = tc.flagMode
			var claim corev1.PersistentVolumeClaim
			require.NoError(t, e.Client.Get(context.Background(), clientObjectKey("app", "data-db-0"), &claim))
			claim.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse(tc.request)
			require.NoError(t, e.Client.Update(context.Background(), &claim))
			s, err := e.Plan(context.Background(), cfg)
			require.NoError(t, err)
			require.Equal(t, tc.want, s.Options.VerificationMode)
			require.NoError(t, validateState(s))
		})
	}
}

// 报告的 Match 按检查点档位取对应记录：fast 档没有内容摘要也呈现匹配
// 成功，避免消费方把所有快速档卷误读为校验失败。
func TestSummaryMatchFollowsCheckpointTier(t *testing.T) {
	reportMatch := func(s *State) any {
		data, err := json.Marshal(Summary(s))
		require.NoError(t, err)
		var report struct {
			Workloads []struct {
				Volumes []map[string]any `json:"volumes"`
			} `json:"Workloads"`
		}
		require.NoError(t, json.Unmarshal(data, &report))
		require.NotEmpty(t, report.Workloads[0].Volumes)
		return report.Workloads[0].Volumes[0]["Match"]
	}
	fast := matchedRecord("fast")
	fast.Workloads[0].Volumes[0].SourceDigest = nil
	fast.Workloads[0].Volumes[0].TargetDigest = nil
	require.Equal(t, true, reportMatch(fast))

	aligned := matchedRecord("fast")
	aligned.Workloads[0].Volumes[0].SourceTree, aligned.Workloads[0].Volumes[0].TargetTree = nil, nil
	require.NotEqual(t, true, reportMatch(aligned))

	// fast 档即使残留不一致的内容摘要，Match 也只看结构比对。
	fastStale := matchedRecord("fast")
	fastStale.Workloads[0].Volumes[0].TargetDigest = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 8}
	require.Equal(t, true, reportMatch(fastStale))

	strict := matchedRecord("strict")
	require.Equal(t, true, reportMatch(strict))
	strict.Workloads[0].Volumes[0].TargetDigest = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 8}
	require.Equal(t, false, reportMatch(strict))
}
