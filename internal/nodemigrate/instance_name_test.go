package nodemigrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestReplacementNameUsesReplicaSetPrefixAndSurvivesStateRoundTrip(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	// An already migrated source name must not become the next replacement prefix.
	w.Instance.Pod.Name = "km-move-earlier-task-instance"
	name := replacementName(e.State, w)
	require.Regexp(t, `^db-rs-[bcdfghjklmnpqrstvwxz2456789]{5}$`, name)
	require.NotContains(t, name, "km-move")
	require.Empty(t, validation.IsDNS1123Subdomain(name))

	data, err := json.Marshal(e.State)
	require.NoError(t, err)
	var restored State
	require.NoError(t, json.Unmarshal(data, &restored))
	require.Equal(t, name, replacementName(&restored, restored.Workloads[0]))

	other := copyNamingWorkload(t, w)
	other.Instance.Pod.UID = "another-instance-of-the-same-replicaset"
	require.NotEqual(t, name, replacementName(e.State, other), "two source instances of one RS need different target names")
	other = copyNamingWorkload(t, w)
	other.Instance.ReplicaSet.UID = "another-replicaset-identity"
	require.NotEqual(t, name, replacementName(e.State, other))
	otherState := *e.State
	otherState.ID = "fedcba9876543210"
	require.NotEqual(t, name, replacementName(&otherState, w), "different migration tasks must not claim the same target name")
}

func TestReplacementNameBoundsLongReplicaSetPrefixWithoutIdentityCollision(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	for _, rsName := range []string{
		strings.Repeat("a", 57) + "-first-tail",
		strings.Repeat("a", 56) + "-" + strings.Repeat("b", 63),
		strings.Repeat("a", 56) + "." + strings.Repeat("b", 63),
	} {
		t.Run(rsName, func(t *testing.T) {
			current := copyNamingWorkload(t, w)
			current.Instance.ReplicaSet.Name = rsName
			name := replacementName(e.State, current)
			require.LessOrEqual(t, len(name), 63)
			require.Empty(t, validation.IsDNS1123Subdomain(name))
			require.Regexp(t, `-[bcdfghjklmnpqrstvwxz2456789]{5}$`, name)
			require.True(t, strings.HasPrefix(name, strings.Repeat("a", 56)))
			other := copyNamingWorkload(t, current)
			other.Instance.ReplicaSet.Name = rsName + "-different-tail"
			require.NotEqual(t, name, replacementName(e.State, other), "truncated-away RS name bytes must remain part of the target identity")
		})
	}
}

func TestReplacementNameCollisionIsRejectedBeforeAnyAPIOrCheckpoint(t *testing.T) {
	for _, recorded := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("%d-recorded-names", recorded), func(t *testing.T) {
			e, first := deploymentFixture(t, nil)
			// Fixed SHA256 collision for task/ns/RS identity from this fixture:
			// both first-eight-byte values modulo 27^5 are 5053060.
			first.Instance.Pod.Name = "source-instance-one"
			first.Instance.Pod.UID = "collision-source-5017"
			first.Replicas = 2
			first.Volumes = nil
			first.Template.Spec.Volumes = nil
			first.Instance.Pod.Spec.Volumes = nil
			first.Instance.ReplicaSet.Spec.Replicas = pointer(int32(2))
			first.Instance.ReplicaSet.Spec.Template.Spec.Volumes = nil
			first.Instance.DeploymentSpec.Replicas = pointer(int32(2))
			first.Instance.DeploymentSpec.Template.Spec.Volumes = nil
			require.NoError(t, validateState(e.State), "the first instance alone must remain valid")
			second := copyNamingWorkload(t, first)
			second.Instance.Pod.Name = "source-instance-two"
			second.Instance.Pod.UID = "collision-source-9479"
			name := replacementName(e.State, first)
			require.Equal(t, name, replacementName(e.State, second), "use a real fixed digest collision, not a stubbed name generator")
			if recorded >= 1 {
				first.Instance.ReplacementName = name
			}
			if recorded == 2 {
				second.Instance.ReplacementName = name
			}
			e.State.Workloads = []*Workload{first, second}
			require.NoError(t, validateInstanceState(e.State, first))
			require.NoError(t, validateInstanceState(e.State, second))
			require.ErrorContains(t, validateState(e.State), name)
			require.ErrorContains(t, CheckExecutionState(e.State), name)

			apiCalls, saves, hostCalls := 0, 0, 0
			unexpectedAPI := errors.New("unexpected API call before collision rejection")
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
					apiCalls++
					return unexpectedAPI
				},
				List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
					apiCalls++
					return unexpectedAPI
				},
				Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
					apiCalls++
					return unexpectedAPI
				},
				Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
					apiCalls++
					return unexpectedAPI
				},
				Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
					apiCalls++
					return unexpectedAPI
				},
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					apiCalls++
					return unexpectedAPI
				},
			})
			e.Save = func(*State) error { saves++; return errors.New("unexpected checkpoint") }
			e.Hosts = hostFunc(func(context.Context, Host, string) (string, error) {
				hostCalls++
				return "", errors.New("unexpected host command")
			})
			before, err := json.Marshal(e.State)
			require.NoError(t, err)
			require.ErrorContains(t, e.Apply(t.Context(), true), name)
			require.Zero(t, apiCalls)
			require.Zero(t, saves)
			require.Zero(t, hostCalls)
			after, err := json.Marshal(e.State)
			require.NoError(t, err)
			require.JSONEq(t, string(before), string(after))
		})
	}
}

func TestReplacementCreateLostResponseResumesSameNameAndUID(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	path := filepath.Join(t.TempDir(), "state.json")
	e.State.Options.StatePath = path
	e.Save = func(s *State) error { return SaveState(path, s) }
	wanted := replacementName(e.State, w)
	lostResponse := errors.New("replacement created but response lost")
	creates, deletes := 0, 0
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok && pod.Name == wanted {
				creates++
				persisted, err := LoadState(path)
				require.NoError(t, err)
				require.Equal(t, pod.Name, persisted.Workloads[0].Instance.ReplacementName, "target name must be durable before its CREATE")
				require.Empty(t, persisted.Workloads[0].Instance.ReplacementUID)
				if err = c.Create(ctx, obj, opts...); err != nil {
					return err
				}
				return lostResponse
			}
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, pod := obj.(*corev1.Pod); pod && obj.GetName() == wanted {
				deletes++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	require.ErrorIs(t, e.Apply(t.Context(), true), lostResponse)
	require.Equal(t, 1, creates)
	var created corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Namespace: w.Namespace, Name: wanted}, &created))
	require.NotEmpty(t, created.UID)
	require.True(t, ownedBy(&created, w.Instance.ReplicaSet.UID))

	loaded, err := LoadState(path)
	require.NoError(t, err)
	e.State = loaded
	w = loaded.Workloads[0]
	require.Equal(t, wanted, w.Instance.ReplacementName)
	require.Empty(t, w.Instance.ReplacementUID, "a lost CREATE response has not yet recorded the target identity")
	require.NoError(t, e.Apply(t.Context(), true))
	require.NoError(t, e.Verify(t.Context()))
	require.Equal(t, 1, creates, "resume must rejoin the existing deterministic name, never issue a second CREATE")
	require.Zero(t, deletes)
	require.Equal(t, created.UID, w.Instance.ReplacementUID)
	var after corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&created), &after))
	require.Equal(t, created.UID, after.UID)
	require.Equal(t, phaseStarted, w.Phase)
}

func TestReplacementNameCheckpointFailurePreventsCreateAndAllowsResume(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	path := filepath.Join(t.TempDir(), "state.json")
	e.State.Options.StatePath = path
	wanted := replacementName(e.State, w)
	checkpointFailure := errors.New("cannot persist replacement name")
	blocked := true
	e.Save = func(s *State) error {
		if blocked && s.Workloads[0].Instance.ReplacementName != "" {
			return checkpointFailure
		}
		return SaveState(path, s)
	}
	creates := 0
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, pod := obj.(*corev1.Pod); pod && obj.GetName() == wanted {
				creates++
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	require.ErrorIs(t, e.Apply(t.Context(), true), checkpointFailure)
	require.Zero(t, creates)
	var absent corev1.Pod
	require.True(t, apierrors.IsNotFound(e.Client.Get(t.Context(), client.ObjectKey{Namespace: w.Namespace, Name: wanted}, &absent)))
	loaded, err := LoadState(path)
	require.NoError(t, err)
	require.Empty(t, loaded.Workloads[0].Instance.ReplacementName, "a failed write must not be mistaken for a durable creation intent")
	blocked = false
	e.State = loaded
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, 1, creates)
	require.Equal(t, wanted, loaded.Workloads[0].Instance.ReplacementName)
	require.NoError(t, e.Verify(t.Context()))
}

func TestReplacementNameRepeatedCheckpointFailureCannotCreateOnSameEngine(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	for _, volume := range w.Volumes {
		volume.Phase = phaseSwitched
	}
	w.Phase = phaseStarting
	wanted := replacementName(e.State, w)
	checkpointFailure := errors.New("replacement intent is not durable")
	saves, targetReads, creates := 0, 0, 0
	e.Save = func(*State) error { saves++; return checkpointFailure }
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, pod := obj.(*corev1.Pod); pod && key.Namespace == w.Namespace && key.Name == wanted {
				targetReads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, pod := obj.(*corev1.Pod); pod {
				creates++
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	for attempt := 0; attempt < 2; attempt++ {
		require.ErrorIs(t, e.startInstance(t.Context(), w), checkpointFailure)
		require.Equal(t, wanted, w.Instance.ReplacementName, "an in-memory name is not proof that its checkpoint was saved")
	}
	require.Equal(t, 2, saves)
	require.Zero(t, targetReads, "each entry must persist the intent before looking up or creating its target")
	require.Zero(t, creates)
}

func TestReplacementNameConflictsNeverAdoptOrModifyUnrelatedPod(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alter func(*corev1.Pod)
	}{
		{"foreign-owner", func(p *corev1.Pod) { p.OwnerReferences[0].UID = "foreign-replicaset" }},
		{"missing-operation", func(p *corev1.Pod) { delete(p.Labels, labelKey) }},
		{"foreign-operation", func(p *corev1.Pod) { p.Labels[labelKey] = "another-operation" }},
		{"wrong-target", func(p *corev1.Pod) { p.Spec.NodeSelector[hostnameLabel] = "another-node" }},
		{"already-recorded-different-uid", func(*corev1.Pod) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w := deploymentFixture(t, nil)
			for _, volume := range w.Volumes {
				volume.Phase = phaseSwitched
			}
			w.Phase = phaseStarting
			wanted := replacementName(e.State, w)
			pod := namingReplacementPod(e, w, wanted)
			tc.alter(pod)
			require.NoError(t, e.Client.Create(t.Context(), pod))
			var before corev1.Pod
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(pod), &before))
			if tc.name == "already-recorded-different-uid" {
				w.Instance.ReplacementName = wanted
				w.Instance.ReplacementUID = "previously-observed-target"
			}
			writes := 0
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
				Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
					writes++
					return errors.New("unexpected CREATE")
				},
				Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
					writes++
					return errors.New("unexpected UPDATE")
				},
				Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
					writes++
					return errors.New("unexpected PATCH")
				},
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					writes++
					return errors.New("unexpected DELETE")
				},
			})
			require.Error(t, e.startInstance(t.Context(), w))
			require.Zero(t, writes)
			var after corev1.Pod
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(pod), &after))
			require.Equal(t, before, after)
			if tc.name == "already-recorded-different-uid" {
				require.Equal(t, types.UID("previously-observed-target"), w.Instance.ReplacementUID)
			} else {
				require.Empty(t, w.Instance.ReplacementUID)
			}
		})
	}
}

func TestReplacementNameRejectsLegacyRecordWithoutTouchingExistingPod(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	require.NoError(t, validateState(e.State))
	w.Instance.ReplacementName = holdName(e.State, w)
	require.Error(t, validateInstanceState(e.State, w))
	path := filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, SaveState(path, e.State))
	_, err := LoadState(path)
	require.Error(t, err, "legacy km-move replacement records are explicitly unsupported")
	for _, volume := range w.Volumes {
		volume.Phase = phaseSwitched
	}
	w.Phase = phaseStarting
	legacy := namingReplacementPod(e, w, w.Instance.ReplacementName)
	require.NoError(t, e.Client.Create(t.Context(), legacy))
	var before corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(legacy), &before))
	writes := 0
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			writes++
			return errors.New("unexpected CREATE")
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			writes++
			return errors.New("unexpected UPDATE")
		},
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			writes++
			return errors.New("unexpected PATCH")
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			writes++
			return errors.New("unexpected DELETE")
		},
	})
	require.Error(t, e.startInstance(t.Context(), w))
	require.Zero(t, writes)
	var after corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(legacy), &after))
	require.Equal(t, before, after)
}

func TestReplacementNamingKeepsAdmissionAndStatefulSetIdentities(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	policy, binding := e.holdObjects(w)
	require.Equal(t, "km-move-0123456789abcdef-66f0b5c42d62", policy.Name)
	require.Equal(t, policy.Name, binding.Name)
	require.Contains(t, policy.Spec.MatchConditions[1].Expression, string(w.Instance.ReplicaSet.UID))
	w.Instance.ReplacementName = replacementName(e.State, w)
	afterPolicy, afterBinding := e.holdObjects(w)
	require.Equal(t, policy, afterPolicy)
	require.Equal(t, binding, afterBinding)
	require.NotEqual(t, policy.Name, w.Instance.ReplacementName)

	stsEngine, stsWorkload := instanceFixture(t)
	require.Equal(t, "km-move-0123456789abcdef-4b0a4d88c090", holdName(stsEngine.State, stsWorkload))
	original := stsWorkload.Instance.Pod.DeepCopy()
	require.NoError(t, stsEngine.Apply(t.Context(), true))
	require.Empty(t, stsWorkload.Instance.ReplacementName)
	var target corev1.Pod
	require.NoError(t, stsEngine.Client.Get(t.Context(), client.ObjectKeyFromObject(original), &target))
	require.Equal(t, original.Name, target.Name)
	require.NotEqual(t, original.UID, target.UID)
	require.Equal(t, stsEngine.State.Target.Name, target.Spec.NodeName)
	require.Equal(t, target.UID, stsWorkload.Instance.ReplacementUID)
	require.NoError(t, stsEngine.Verify(t.Context()))
}

func copyNamingWorkload(t *testing.T, w *Workload) *Workload {
	t.Helper()
	data, err := json.Marshal(w)
	require.NoError(t, err)
	var copied Workload
	require.NoError(t, json.Unmarshal(data, &copied))
	return &copied
}

func namingReplacementPod(e *Engine, w *Workload, name string) *corev1.Pod {
	template := w.Instance.ReplicaSet.Spec.Template.DeepCopy()
	if template.Labels == nil {
		template.Labels = map[string]string{}
	}
	template.Labels[labelKey] = e.State.ID
	if template.Spec.NodeSelector == nil {
		template.Spec.NodeSelector = map[string]string{}
	}
	template.Spec.NodeSelector[hostnameLabel] = e.State.Target.Name
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.Namespace, UID: "existing-named-target", Labels: template.Labels, OwnerReferences: []metav1.OwnerReference{*metav1.GetControllerOf(&w.Instance.Pod)}}, Spec: template.Spec}
}
