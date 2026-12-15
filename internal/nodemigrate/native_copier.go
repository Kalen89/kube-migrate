package nodemigrate

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

const (
	nativeManagedByLabel = "app.kubernetes.io/managed-by"
	nativeManagedByValue = "kube-migrate"
	nativeOpLabel        = "kube-migrate.io/operation"
	nativeCopyIDLabel    = "kube-migrate.io/copy-id"
	nativeAttemptLabel   = "kube-migrate.io/attempt"
	nativeRoleLabel      = "kube-migrate.io/role"
	nativeMoverPort      = int32(moverproto.DefaultPort)
	nativeMoverTLSDir    = "/run/km-tls"
	nativeMoverBinary    = "/usr/local/bin/kube-migrate-mover"
	nativeMoverWorkDir   = "/run/km-work"
)

type nativeCopier struct {
	engine           *Engine
	finalSyncExclude []byte
}

// NewManifestNativeCopier forces updates for files outside the supplied filter.
// An empty filter forces updates for every file and supports online promotion.
func (e *Engine) NewManifestNativeCopier(exclude []byte) Copier {
	return &nativeCopier{engine: e, finalSyncExclude: append([]byte{}, exclude...)}
}

func newAttemptID() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("生成本轮复制 attemptID 失败: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

func nativeLabels(state *State, copyID, attemptID, role string) map[string]string {
	return map[string]string{
		nativeManagedByLabel: nativeManagedByValue,
		nativeOpLabel:        state.ID,
		nativeCopyIDLabel:    copyID,
		nativeAttemptLabel:   attemptID,
		nativeRoleLabel:      role,
	}
}

func generateEphemeralTLSMaterial(serviceHost string) (map[string][]byte, error) {
	now := time.Now()
	ca := &x509.Certificate{
		Subject:               pkix.Name{CommonName: "kube-migrate attempt CA"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	if err != nil {
		return nil, err
	}
	material := map[string][]byte{moverproto.CACertKey: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})}
	for _, role := range []struct {
		cert, key string
		usage     x509.ExtKeyUsage
		names     []string
	}{
		{moverproto.ServerCertKey, moverproto.ServerKeyKey, x509.ExtKeyUsageServerAuth, []string{serviceHost}},
		{moverproto.ClientCertKey, moverproto.ClientKeyKey, x509.ExtKeyUsageClientAuth, nil},
	} {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		leaf := &x509.Certificate{
			NotBefore:   ca.NotBefore,
			NotAfter:    ca.NotAfter,
			DNSNames:    role.names,
			KeyUsage:    x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{role.usage},
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, caKey)
		if err != nil {
			return nil, err
		}
		privateDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			return nil, err
		}
		material[role.cert] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		material[role.key] = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER})
	}
	return material, nil
}

func (c *nativeCopier) Copy(ctx context.Context, state *State, w *Workload) error {
	e := c.engine
	if strings.TrimSpace(state.Options.MoverImage) == "" {
		return errors.New("必须配置 --mover-image")
	}
	copyStage := "final-sync"
	if w.Volume.Phase == phasePrecopying {
		copyStage = "online-precopy"
	}
	limit := state.Options.CopyTimeout
	if limit <= 0 {
		limit = 12 * time.Hour
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	// 1. Resume any pending cleanup before starting or rejoining.
	if w.Volume.CopyCleanup != nil {
		if err := c.cleanup(ctx, state, w); err != nil {
			return err
		}
		if w.Volume.CopySucceeded {
			return nil
		}
	}

	// 2. If a previous attempt was persisted, check whether its target Pod failed or succeeded.
	var targetPod *corev1.Pod
	if attempt := w.Volume.CopyAttempt; attempt != nil {
		if attempt.SourcePVCUID != w.Volume.PVC.UID || attempt.TargetPVCUID != w.Volume.TemporaryUID {
			return errors.New("已记录的复制轮次 PVC UID 与当前卷不匹配，拒绝继续")
		}
		pod, err := c.getClaimedTargetPod(ctx, w, attempt)
		if err != nil {
			return err
		}
		failed := pod != nil && pod.Status.Phase == corev1.PodFailed
		if failed {
			if pod.Status.Reason == "NodeLost" {
				return fmt.Errorf("复制 Pod %s 所在节点失联，需确认旧写入进程已退出", pod.Name)
			}
			if err := e.logCopyFailure(w, errors.New(podFailureSummary(pod))); err != nil {
				return err
			}
			if err := c.cleanup(ctx, state, w); err != nil {
				return err
			}
		} else if pod != nil {
			reason := "rejoin"
			message := "接续已记录的 native 复制 Pod；尚未确认本轮完成"
			if pod.Status.Phase == corev1.PodSucceeded {
				reason = "reuse-success"
				message = "复用已成功的 native 复制 Pod；确认结果后清理助手，随后继续迁移"
			}
			e.observe(progress.Event{
				Level: progress.Info, Kind: "message", Stage: copyStage, Resource: workloadKey(w), Message: message,
				Fields: map[string]string{"pvc": w.Namespace + "/" + w.Volume.PVC.Name, "pod": pod.Name, "attempt": attempt.ID, "reason": reason},
			})
			targetPod = pod
		}
	}

	// 3. If already marked succeeded from a prior crash before cleanup finished, finish cleanup.
	if targetPod == nil && w.Volume.CopySucceeded {
		if w.Volume.CopyAttempt != nil {
			return c.cleanup(ctx, state, w)
		}
		return e.waitCopyReleased(ctx, w)
	}

	// 4. Create or finish creating the 4 helpers for this attempt.
	if targetPod == nil {
		if err := e.ValidateBindings(ctx, w); err != nil {
			return err
		}
		if w.Volume.CopyAttempt == nil {
			if blockers, err := e.copyMountBlockers(ctx, w); err != nil {
				return err
			} else if len(blockers) > 0 {
				return fmt.Errorf("拒绝启动复制，%s", copyBlockerMessage(w, blockers))
			}
			if err := e.checkVolumeMounts(ctx, w); err != nil {
				return err
			}
			if w.Instance != nil && w.Volume.Phase == phaseCopying {
				if err := e.instanceStopped(ctx, w); err != nil {
					return err
				}
			}
			if err := c.requireAbsent(ctx, w); err != nil {
				return err
			}
			attemptID, err := newAttemptID()
			if err != nil {
				return err
			}
			prefix := "km-" + w.Volume.CopyID + "-" + attemptID
			// Persist deterministic names and PVC UIDs BEFORE creating any Kubernetes object.
			w.Volume.CopyAttempt = &CopyAttempt{
				ID:           attemptID,
				SecretName:   prefix + "-tls",
				SourceName:   prefix + "-src",
				ServiceName:  prefix + "-src",
				TargetName:   prefix + "-dst",
				SourcePVCUID: w.Volume.PVC.UID,
				TargetPVCUID: w.Volume.TemporaryUID,
			}
			w.Volume.CopyRuntimeMillis = nil
			if err := e.checkpoint(); err != nil {
				return err
			}
		}
		var err error
		targetPod, err = c.ensureHelpers(ctx, state, w, w.Volume.CopyAttempt)
		if err != nil {
			return err
		}
	}

	// 5. Stream live progress logs (best-effort) while polling target Pod completion.
	var observedSyncMs atomic.Int64
	observedSyncMs.Store(-1)
	logCtx, cancelLogs := context.WithCancel(ctx)
	var logDone chan struct{}
	stopLogs := func() {
		cancelLogs()
		if logDone != nil {
			<-logDone
		}
	}
	defer stopLogs()
	if e.LogStream != nil {
		logDone = make(chan struct{})
		go func() {
			defer close(logDone)
			c.streamProgress(logCtx, w, targetPod.Name, targetPod.UID, copyStage, &observedSyncMs)
		}()
	}

	key := types.NamespacedName{Namespace: w.Namespace, Name: targetPod.Name}
	uid := targetPod.UID
	started, last := time.Now(), time.Time{}
	targetFailed := false
	if err := pollWithBackoff(ctx, 0, func(ctx context.Context) (bool, error) {
		var current corev1.Pod
		if err := e.Client.Get(ctx, key, &current); err != nil {
			return false, err
		}
		if current.UID != uid {
			return false, errors.New("运行中的复制 Pod 身份改变")
		}
		if time.Since(last) >= 15*time.Second {
			total := uint64(0)
			if w.Volume.SourceDigest != nil {
				total = w.Volume.SourceDigest.Bytes
			}
			e.logf("native 数据复制进行中 pvc=%s/%s pod=%s phase=%s totalBytes=%d elapsed=%s",
				w.Namespace, w.Volume.PVC.Name, current.Name, current.Status.Phase, total, time.Since(started).Round(time.Second))
			last = time.Now()
		}
		switch current.Status.Phase {
		case corev1.PodFailed:
			targetFailed = current.Status.Reason != "NodeLost"
			return false, fmt.Errorf("native 复制 Pod %s 失败: %s", current.Name, podFailureSummary(&current))
		case corev1.PodSucceeded:
			stopLogs()
			w.Volume.CopyRuntimeMillis = extractSyncRuntimeMillis(&current, observedSyncMs.Load())
			return true, nil
		}
		return false, nil
	}); err != nil {
		if !targetFailed || ctx.Err() != nil {
			return err
		}
		stopLogs()
		if logErr := e.logCopyFailure(w, err); logErr != nil {
			return errors.Join(err, logErr)
		}
		if cleanupErr := c.cleanup(ctx, state, w); cleanupErr != nil {
			return errors.Join(err, fmt.Errorf("回收失败复制助手: %w", cleanupErr))
		}
		e.logf("失败复制助手已回收，resume 将重试本轮 pvc=%s/%s", w.Namespace, w.Volume.PVC.Name)
		return err
	}

	w.Volume.CopySucceeded = true
	if err := e.checkpoint(); err != nil {
		return err
	}
	return c.cleanup(ctx, state, w)
}

func (c *nativeCopier) getClaimedTargetPod(ctx context.Context, w *Workload, attempt *CopyAttempt) (*corev1.Pod, error) {
	var pod corev1.Pod
	err := c.engine.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: attempt.TargetName}, &pod)
	if apierrors.IsNotFound(err) {
		if attempt.TargetUID != "" && !w.Volume.CopySucceeded {
			return nil, missingCopyTarget(attempt)
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := c.verifyAttemptOwnership(&pod, w.Volume.CopyID, attempt.ID, attempt.TargetUID); err != nil {
		return nil, err
	}
	if !podMountsClaim(&pod, w.Volume.TemporaryPVC, false) {
		return nil, fmt.Errorf("目标复制 Pod %s 未挂载预期目标 PVC %s", pod.Name, w.Volume.TemporaryPVC)
	}
	if attempt.TargetUID == "" {
		attempt.TargetUID = pod.UID
		if err := c.engine.checkpoint(); err != nil {
			return nil, err
		}
	}
	return &pod, nil
}

func missingCopyTarget(attempt *CopyAttempt) error {
	return fmt.Errorf("已记录的复制 Pod %s (UID %s) 已消失，无法确认旧写入进程退出；拒绝重建", attempt.TargetName, attempt.TargetUID)
}

func (c *nativeCopier) verifyAttemptOwnership(obj client.Object, copyID, attemptID string, expectedUID types.UID) error {
	labels := obj.GetLabels()
	if labels[nativeManagedByLabel] != nativeManagedByValue ||
		labels[nativeOpLabel] != c.engine.State.ID ||
		labels[nativeCopyIDLabel] != copyID ||
		labels[nativeAttemptLabel] != attemptID {
		return fmt.Errorf("native 辅助资源 %s 归属不匹配，拒绝接管", obj.GetName())
	}
	if expectedUID != "" && obj.GetUID() != expectedUID {
		return fmt.Errorf("native 辅助资源 %s UID 改变，拒绝接管", obj.GetName())
	}
	return nil
}

func (c *nativeCopier) ensureHelpers(ctx context.Context, state *State, w *Workload, attempt *CopyAttempt) (*corev1.Pod, error) {
	e := c.engine
	copyID := w.Volume.CopyID

	pullSecrets, err := e.PullSecrets(ctx, w.Namespace, &w.Template.Spec, e.State.Options.MoverPullSecret)
	if err != nil {
		return nil, err
	}

	// 1. Secret (create or claim existing from partial crash).
	useManifest := c.finalSyncExclude != nil
	var existingSecret corev1.Secret
	err = e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: attempt.SecretName}, &existingSecret)
	if apierrors.IsNotFound(err) {
		if attempt.SecretUID != "" {
			return nil, fmt.Errorf("已记录的临时 TLS Secret %s 已消失，拒绝在本轮重新生成密钥", attempt.SecretName)
		}
		keyData, genErr := generateEphemeralTLSMaterial(attempt.ServiceName)
		if genErr != nil {
			return nil, genErr
		}
		if useManifest {
			keyData[moverproto.ManifestExcludeKey] = c.finalSyncExclude
		}
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      attempt.SecretName,
				Namespace: w.Namespace,
				Labels:    nativeLabels(state, copyID, attempt.ID, "secret"),
			},
			Type: corev1.SecretTypeOpaque,
			Data: keyData,
		}
		if createErr := e.Client.Create(ctx, secret); createErr != nil {
			return nil, fmt.Errorf("创建临时 TLS Secret 失败: %w", createErr)
		}
		attempt.SecretUID = secret.UID
		if cpErr := e.checkpoint(); cpErr != nil {
			return nil, cpErr
		}
	} else if err != nil {
		return nil, err
	} else {
		if vErr := c.verifyAttemptOwnership(&existingSecret, copyID, attempt.ID, attempt.SecretUID); vErr != nil {
			return nil, vErr
		}
		if w.Volume.Phase == phasePrecopying {
			// Resume the online mode saved by this attempt's Secret.
			_, useManifest = existingSecret.Data[moverproto.ManifestExcludeKey]
		}
		if attempt.SecretUID == "" {
			attempt.SecretUID = existingSecret.UID
			if cpErr := e.checkpoint(); cpErr != nil {
				return nil, cpErr
			}
		}
	}

	// 2. Source Pod (read-only PVC mount, only server credentials mounted via items, no SA token).
	automountFalse := false
	secretMode := int32(0o400)
	var existingSrc corev1.Pod
	err = e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: attempt.SourceName}, &existingSrc)
	if apierrors.IsNotFound(err) {
		srcTolerations := helperTolerations(state.SourceTaints)
		srcTolerations = append(srcTolerations, corev1.Toleration{
			Key: "node.kubernetes.io/unschedulable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		})
		srcPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      attempt.SourceName,
				Namespace: w.Namespace,
				Labels:    nativeLabels(state, copyID, attempt.ID, "source"),
			},
			Spec: corev1.PodSpec{
				RestartPolicy:                corev1.RestartPolicyNever,
				AutomountServiceAccountToken: &automountFalse,
				ImagePullSecrets:             pullSecrets,
				Tolerations:                  srcTolerations,
				Containers: []corev1.Container{{
					Name:            "mover",
					Image:           state.Options.MoverImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         []string{nativeMoverBinary, "serve", "--port=" + strconv.Itoa(int(nativeMoverPort)), "--tls-dir=" + nativeMoverTLSDir, "--work-dir=" + nativeMoverWorkDir},
					Ports:           []corev1.ContainerPort{{Name: "mtls", ContainerPort: nativeMoverPort, Protocol: corev1.ProtocolTCP}},
					Resources:       serviceResourceFor("source", state.Options.SourceResources),
					ReadinessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(nativeMoverPort)},
						},
						PeriodSeconds: 1,
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "source", MountPath: "/source", ReadOnly: true},
						{Name: "tls", MountPath: nativeMoverTLSDir, ReadOnly: true},
						{Name: "work", MountPath: nativeMoverWorkDir},
					},
				}},
				Volumes: []corev1.Volume{
					{Name: "source", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: w.Volume.PVC.Name, ReadOnly: true}}},
					{Name: "tls", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
						SecretName:  attempt.SecretName,
						DefaultMode: &secretMode,
						Items: []corev1.KeyToPath{
							{Key: moverproto.CACertKey, Path: moverproto.CACertKey},
							{Key: moverproto.ServerCertKey, Path: moverproto.ServerCertKey},
							{Key: moverproto.ServerKeyKey, Path: moverproto.ServerKeyKey},
						},
					}}},
					{Name: "work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				},
			},
		}
		if len(w.SourceNodeSelector) > 0 {
			srcPod.Spec.NodeSelector = maps.Clone(w.SourceNodeSelector)
		}
		if createErr := e.Client.Create(ctx, srcPod); createErr != nil {
			return nil, fmt.Errorf("创建源端 mover Pod 失败: %w", createErr)
		}
		attempt.SourceUID = srcPod.UID
		if cpErr := e.checkpoint(); cpErr != nil {
			return nil, cpErr
		}
	} else if err != nil {
		return nil, err
	} else {
		if vErr := c.verifyAttemptOwnership(&existingSrc, copyID, attempt.ID, attempt.SourceUID); vErr != nil {
			return nil, vErr
		}
		if !podMountsClaim(&existingSrc, w.Volume.PVC.Name, true) {
			return nil, fmt.Errorf("源端复制 Pod %s 未以只读挂载预期源 PVC %s", existingSrc.Name, w.Volume.PVC.Name)
		}
		if attempt.SourceUID == "" {
			attempt.SourceUID = existingSrc.UID
			if cpErr := e.checkpoint(); cpErr != nil {
				return nil, cpErr
			}
		}
	}

	// 3. Service (ClusterIP pointing to this exact attempt's source Pod).
	var existingSvc corev1.Service
	err = e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: attempt.ServiceName}, &existingSvc)
	if apierrors.IsNotFound(err) {
		svc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      attempt.ServiceName,
				Namespace: w.Namespace,
				Labels:    nativeLabels(state, copyID, attempt.ID, "service"),
			},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: nativeLabels(state, copyID, attempt.ID, "source"),
				Ports: []corev1.ServicePort{{
					Name:       "mtls",
					Port:       nativeMoverPort,
					TargetPort: intstr.FromInt32(nativeMoverPort),
					Protocol:   corev1.ProtocolTCP,
				}},
			},
		}
		if createErr := e.Client.Create(ctx, svc); createErr != nil {
			return nil, fmt.Errorf("创建源端 mover Service 失败: %w", createErr)
		}
		attempt.ServiceUID = svc.UID
		if cpErr := e.checkpoint(); cpErr != nil {
			return nil, cpErr
		}
	} else if err != nil {
		return nil, err
	} else {
		if vErr := c.verifyAttemptOwnership(&existingSvc, copyID, attempt.ID, attempt.ServiceUID); vErr != nil {
			return nil, vErr
		}
		if attempt.ServiceUID == "" {
			attempt.ServiceUID = existingSvc.UID
			if cpErr := e.checkpoint(); cpErr != nil {
				return nil, cpErr
			}
		}
	}

	// 4. Target single-writer Pod (RestartPolicy: Never guarantees at most one writer on target PVC).
	var existingDst corev1.Pod
	err = e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: attempt.TargetName}, &existingDst)
	if apierrors.IsNotFound(err) {
		if attempt.TargetUID != "" {
			return nil, missingCopyTarget(attempt)
		}
		keyItems := []corev1.KeyToPath{
			{Key: moverproto.CACertKey, Path: moverproto.CACertKey},
			{Key: moverproto.ClientCertKey, Path: moverproto.ClientCertKey},
			{Key: moverproto.ClientKeyKey, Path: moverproto.ClientKeyKey},
		}
		if useManifest {
			keyItems = append(keyItems, corev1.KeyToPath{Key: moverproto.ManifestExcludeKey, Path: moverproto.ManifestExcludeKey})
		}
		dstPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      attempt.TargetName,
				Namespace: w.Namespace,
				Labels:    nativeLabels(state, copyID, attempt.ID, "target"),
			},
			Spec: corev1.PodSpec{
				RestartPolicy:                corev1.RestartPolicyNever,
				AutomountServiceAccountToken: &automountFalse,
				ImagePullSecrets:             pullSecrets,
				Tolerations:                  helperTolerations(state.TargetTaints),
				NodeSelector:                 maps.Clone(w.TargetNodeSelector),
				Containers: []corev1.Container{{
					Name:            "rsync",
					Image:           state.Options.MoverImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         nativeSyncCommand(state, w, attempt.ServiceName, useManifest),
					Resources:       serviceResourceFor("target", state.Options.TargetResources),
					VolumeMounts: []corev1.VolumeMount{
						{Name: "dest", MountPath: "/dest"},
						{Name: "tls", MountPath: nativeMoverTLSDir, ReadOnly: true},
						{Name: "work", MountPath: nativeMoverWorkDir},
					},
				}},
				Volumes: []corev1.Volume{
					{Name: "dest", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: w.Volume.TemporaryPVC}}},
					{Name: "tls", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
						SecretName:  attempt.SecretName,
						DefaultMode: &secretMode,
						Items:       keyItems,
					}}},
					{Name: "work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				},
			},
		}
		if createErr := e.Client.Create(ctx, dstPod); createErr != nil {
			return nil, fmt.Errorf("创建目标端 mover Pod 失败: %w", createErr)
		}
		attempt.TargetUID = dstPod.UID
		if cpErr := e.checkpoint(); cpErr != nil {
			return nil, cpErr
		}
		return dstPod, nil
	} else if err != nil {
		return nil, err
	}
	if vErr := c.verifyAttemptOwnership(&existingDst, copyID, attempt.ID, attempt.TargetUID); vErr != nil {
		return nil, vErr
	}
	if !podMountsClaim(&existingDst, w.Volume.TemporaryPVC, false) {
		return nil, fmt.Errorf("目标复制 Pod %s 未挂载预期目标 PVC %s", existingDst.Name, w.Volume.TemporaryPVC)
	}
	if attempt.TargetUID == "" {
		attempt.TargetUID = existingDst.UID
		if cpErr := e.checkpoint(); cpErr != nil {
			return nil, cpErr
		}
	}
	return &existingDst, nil
}

func nativeSyncCommand(state *State, w *Workload, srcHost string, manifest bool) []string {
	cmd := []string{
		nativeMoverBinary, "sync",
		"--host=" + srcHost,
		"--port=" + strconv.Itoa(int(nativeMoverPort)),
		"--dest=/dest/",
		"--tls-dir=" + nativeMoverTLSDir,
		"--work-dir=" + nativeMoverWorkDir,
		"--compress=" + strconv.FormatBool(state.Options.RsyncCompress),
	}
	if limit := w.Volume.precopyBandwidthArg(state.Options.RsyncBandwidthLimit); limit != "" {
		cmd = append(cmd, limit)
	}
	firstEmptyTargetCopy := (w.Volume.Phase == phasePrecopying && (w.Volume.Precopy == nil || len(w.Volume.Precopy.Rounds) == 0)) ||
		((!state.Options.Precopy || w.Volume.PrecopySkipped) && w.Volume.Phase != phasePrecopying && !w.Volume.FinalSyncRetry && !w.Volume.CopySucceeded)
	if firstEmptyTargetCopy {
		cmd = append(cmd, "--whole-file")
	}
	if w.Volume.Phase == phasePrecopying {
		cmd = append(cmd, "--allow-vanished")
		if manifest {
			cmd = append(cmd, "--manifest-excludes")
		}
	} else {
		if manifest {
			cmd = append(cmd, "--manifest-excludes", "--fsync")
		} else {
			cmd = append(cmd, "--checksum", "--fsync")
		}
	}
	cmd = append(cmd, "--delete")
	return cmd
}

func extractSyncRuntimeMillis(pod *corev1.Pod, streamSyncMs int64) *int64 {
	// 1. Preferred: structured summary written to /dev/termination-log (survives resume).
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.Name != "rsync" || cs.State.Terminated == nil {
			continue
		}
		if msg := strings.TrimSpace(cs.State.Terminated.Message); msg != "" {
			for _, line := range strings.Split(msg, "\n") {
				if ev, ok := moverproto.ParseLine(line); ok && ev.Kind == moverproto.KindSummary && ev.SyncMs >= 0 {
					ms := ev.SyncMs
					return &ms
				}
			}
		}
		if streamSyncMs >= 0 {
			ms := streamSyncMs
			return &ms
		}
		started := cs.State.Terminated.StartedAt.Time
		finished := cs.State.Terminated.FinishedAt.Time
		if !started.IsZero() && !finished.IsZero() && !finished.Before(started) {
			ms := finished.Sub(started).Milliseconds()
			return &ms
		}
	}
	if streamSyncMs >= 0 {
		ms := streamSyncMs
		return &ms
	}
	return nil
}

func podFailureSummary(pod *corev1.Pod) string {
	if pod.Status.Reason == "NodeLost" {
		return "NodeLost，需确认旧写入进程已退出"
	}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.State.Terminated != nil {
			summary := fmt.Sprintf("container=%s exit=%d reason=%s", cs.Name, cs.State.Terminated.ExitCode, cs.State.Terminated.Reason)
			if cs.State.Terminated.Reason == "OOMKilled" {
				for _, container := range pod.Spec.Containers {
					if limit := container.Resources.Limits.Memory(); container.Name == cs.Name && limit.Sign() > 0 {
						summary += " memoryLimit=" + limit.String()
						break
					}
				}
			}
			return summary
		}
	}
	if pod.Status.Reason != "" {
		return pod.Status.Reason
	}
	return string(pod.Status.Phase)
}

func podMountsClaim(pod *corev1.Pod, claimName string, requireReadOnly bool) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == claimName {
			if requireReadOnly && !vol.PersistentVolumeClaim.ReadOnly {
				return false
			}
			return true
		}
	}
	return false
}

func (c *nativeCopier) streamProgress(ctx context.Context, w *Workload, podName string, uid types.UID, copyStage string, syncMs *atomic.Int64) {
	e := c.engine
	var lastTimestamp time.Time
	const container = "rsync"
	// Keep reconnecting until the copy context ends. The poller remains the
	// authority on success and works even when the pods/log permission is absent.
	_ = pollWithBackoff(ctx, 0, func(ctx context.Context) (bool, error) {
		var pod corev1.Pod
		if err := e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: podName}, &pod); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) {
				return true, nil
			}
			return false, nil
		}
		if pod.UID != uid || pod.Status.Phase == corev1.PodFailed {
			return true, nil
		}
		if pod.Status.Phase != corev1.PodRunning && pod.Status.Phase != corev1.PodSucceeded {
			return false, nil
		}
		var since *metav1.Time
		if !lastTimestamp.IsZero() {
			t := metav1.NewTime(lastTimestamp)
			since = &t
		}
		stream, err := e.LogStream(ctx, w.Namespace, podName, container, since)
		if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil || stream == nil {
			return false, nil
		}
		defer func() { _ = stream.Close() }()
		return c.readProgress(stream, w, podName, copyStage, &lastTimestamp, syncMs), nil
	})
}

func (c *nativeCopier) readProgress(stream io.Reader, w *Workload, podName, copyStage string, lastTimestamp *time.Time, syncMs *atomic.Int64) bool {
	scanner := bufio.NewScanner(stream)
	for scanner.Scan() {
		line := scanner.Text()
		if prefix, message, ok := strings.Cut(line, " "); ok {
			if stamp, err := time.Parse(time.RFC3339Nano, prefix); err == nil {
				if !stamp.After(*lastTimestamp) {
					continue
				}
				*lastTimestamp = stamp
				line = message
			}
		}
		ev, ok := moverproto.ParseLine(line)
		if !ok {
			continue
		}
		switch ev.Kind {
		case moverproto.KindProgress:
			c.engine.observe(progress.Event{
				Level: progress.Wait, Kind: "copy", Stage: copyStage, Resource: workloadKey(w),
				Message: fmt.Sprintf("数据复制进度 %d%% (%d B, %d B/s)", ev.Percent, ev.Bytes, ev.RateBps),
				Fields: map[string]string{
					"pvc":     w.Namespace + "/" + w.Volume.PVC.Name,
					"pod":     podName,
					"bytes":   strconv.FormatInt(ev.Bytes, 10),
					"percent": strconv.Itoa(ev.Percent),
					"rateBps": strconv.FormatInt(ev.RateBps, 10),
				},
			})
		case moverproto.KindSummary:
			if ev.SyncMs >= 0 {
				syncMs.Store(ev.SyncMs)
				return true
			}
		}
	}
	return false
}

func (c *nativeCopier) requireAbsent(ctx context.Context, w *Workload) error {
	for _, list := range []client.ObjectList{&corev1.PodList{}, &corev1.ServiceList{}, &corev1.SecretList{}} {
		if err := c.engine.Client.List(ctx, list, client.InNamespace(w.Namespace), client.MatchingLabels{
			nativeManagedByLabel: nativeManagedByValue,
			nativeCopyIDLabel:    w.Volume.CopyID,
		}); err != nil {
			return err
		}
		items, err := meta.ExtractList(list)
		if err != nil {
			return err
		}
		if len(items) > 0 {
			return errors.New("native 复制名称被已有辅助资源占用，拒绝覆盖")
		}
	}
	return nil
}

func (c *nativeCopier) cleanup(ctx context.Context, _ *State, w *Workload) error {
	attempt := w.Volume.CopyAttempt
	if attempt == nil {
		if w.Volume.CopyCleanup != nil {
			return errors.New("native 复制清理缺少已记录的 attempt")
		}
		return c.engine.waitCopyReleased(ctx, w)
	}
	intent := w.Volume.CopyCleanup
	if intent == nil {
		intent = &CopyCleanupIntent{}
		candidates := []struct {
			kind string
			name string
			uid  types.UID
		}{
			{"Pod", attempt.TargetName, attempt.TargetUID},
			{"Pod", attempt.SourceName, attempt.SourceUID},
			{"Service", attempt.ServiceName, attempt.ServiceUID},
			{"Secret", attempt.SecretName, attempt.SecretUID},
		}
		for _, item := range candidates {
			obj := newNativeObject(item.kind)
			err := c.engine.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: item.name}, obj)
			if apierrors.IsNotFound(err) {
				if item.kind == "Pod" && item.name == attempt.TargetName && attempt.TargetUID != "" && !w.Volume.CopySucceeded {
					return missingCopyTarget(attempt)
				}
				continue
			}
			if err != nil {
				return err
			}
			if err := c.verifyAttemptOwnership(obj, w.Volume.CopyID, attempt.ID, item.uid); err != nil {
				return err
			}
			intent.Resources = append(intent.Resources, CopyCleanupResource{
				Kind:            item.kind,
				Name:            obj.GetName(),
				UID:             obj.GetUID(),
				ResourceVersion: obj.GetResourceVersion(),
			})
		}
		w.Volume.CopyCleanup = intent
		if err := c.engine.checkpoint(); err != nil {
			return err
		}
	}
	if err := validateNativeCopyCleanup(attempt, intent); err != nil {
		return err
	}
	order := map[string]int{"Pod": 1, "Service": 2, "Secret": 3}
	for pass := 1; pass <= 3; pass++ {
		for i := range intent.Resources {
			saved := &intent.Resources[i]
			if order[saved.Kind] != pass {
				continue
			}
			if err := c.deleteNativeResource(ctx, w, attempt.ID, saved); err != nil {
				return err
			}
		}
	}

	if err := c.engine.Wait(ctx, "复制助手清理", func(ctx context.Context) (bool, error) {
		for _, saved := range intent.Resources {
			obj := newNativeObject(saved.Kind)
			key := types.NamespacedName{Namespace: w.Namespace, Name: saved.Name}
			err := c.engine.Client.Get(ctx, key, obj)
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return false, err
			}
			if obj.GetUID() != saved.UID {
				return false, fmt.Errorf("清理期间复制助手 %s/%s 被替换", saved.Kind, saved.Name)
			}
			return false, nil
		}
		return true, nil
	}); err != nil {
		return err
	}
	if err := c.engine.waitCopyReleased(ctx, w); err != nil {
		return err
	}

	w.Volume.CopyCleanup = nil
	w.Volume.CopyAttempt = nil
	return c.engine.checkpoint()
}

func (c *nativeCopier) deleteNativeResource(ctx context.Context, w *Workload, attemptID string, saved *CopyCleanupResource) error {
	copyID := w.Volume.CopyID
	propagation := metav1.DeletePropagationBackground
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		obj := newNativeObject(saved.Kind)
		if obj == nil {
			return fmt.Errorf("不支持的 native 清理资源类型 %s", saved.Kind)
		}
		key := types.NamespacedName{Namespace: w.Namespace, Name: saved.Name}
		if err := c.engine.Client.Get(ctx, key, obj); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		labels := obj.GetLabels()
		if obj.GetUID() != saved.UID ||
			labels[nativeManagedByLabel] != nativeManagedByValue ||
			labels[nativeOpLabel] != c.engine.State.ID ||
			labels[nativeCopyIDLabel] != copyID ||
			labels[nativeAttemptLabel] != attemptID {
			return fmt.Errorf("native 辅助资源 %s/%s UID 或归属改变，拒绝删除", saved.Kind, saved.Name)
		}
		uid := obj.GetUID()
		rv := obj.GetResourceVersion()
		err := c.engine.Client.Delete(ctx, obj, &client.DeleteOptions{
			Preconditions:     &metav1.Preconditions{UID: &uid, ResourceVersion: &rv},
			PropagationPolicy: &propagation,
		})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	})
}

func newNativeObject(kind string) client.Object {
	switch kind {
	case "Pod":
		return &corev1.Pod{}
	case "Service":
		return &corev1.Service{}
	case "Secret":
		return &corev1.Secret{}
	default:
		return nil
	}
}

func validateNativeCopyCleanup(a *CopyAttempt, intent *CopyCleanupIntent) error {
	if a == nil {
		return errors.New("复制清理缺少对应的原生复制轮次")
	}
	expectedUIDs := map[string]types.UID{
		"Pod/" + a.SourceName:      a.SourceUID,
		"Pod/" + a.TargetName:      a.TargetUID,
		"Service/" + a.ServiceName: a.ServiceUID,
		"Secret/" + a.SecretName:   a.SecretUID,
	}
	for _, r := range intent.Resources {
		key := r.Kind + "/" + r.Name
		uid, known := expectedUIDs[key]
		if !known || r.Name == "" || r.UID == "" || (uid != "" && r.UID != uid) {
			return fmt.Errorf("复制清理意图包含不属于本轮 attempt 的资源 %s", key)
		}
		delete(expectedUIDs, key)
	}
	return nil
}
