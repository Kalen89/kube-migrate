package nodemigrate

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	leaseDurationSeconds int32 = 60
	leaseRequestTimeout        = 10 * time.Second
)

// var 而非 const 仅为单测缩短时间窗；生产语义见各注释。
var (
	leaseRenewInterval = 15 * time.Second
	// 单次续租超时即弃锁会把几十秒的 API 抖动放大成整趟迁移中止；
	// 距上次成功超过该宽限才弃锁，最坏情况下弃锁时租约仍有 25s 未过期。
	leaseRenewGrace = 35 * time.Second
)

var errLeaseOwnershipLost = errors.New("迁移锁所有权已改变")

func leaseLostPermanently(err error) bool {
	return errors.Is(err, errLeaseOwnershipLost) || apierrors.IsNotFound(err)
}

func (e *Engine) acquireLease(ctx context.Context) (*coordinationv1.Lease, error) {
	key := types.NamespacedName{Namespace: systemNamespace, Name: leaseName}
	var lease coordinationv1.Lease
	err := e.Client.Get(ctx, key, &lease)
	now := metav1.NewMicroTime(time.Now())
	holder := e.State.ID + "/" + rand.Text()
	if apierrors.IsNotFound(err) {
		lease = coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace,
			Labels: map[string]string{labelKey: e.State.ID}}, Spec: coordinationv1.LeaseSpec{
			HolderIdentity: &holder, LeaseDurationSeconds: pointer(leaseDurationSeconds), AcquireTime: &now, RenewTime: &now}}
		if err := e.Client.Create(ctx, &lease); err != nil {
			return nil, err
		}
		return &lease, nil
	}
	if err != nil {
		return nil, err
	}
	if lease.Labels[labelKey] == "" {
		return nil, errors.New("迁移锁名称被其他资源占用")
	}
	if lease.Spec.HolderIdentity != nil {
		renewed := lease.CreationTimestamp.Time
		if lease.Spec.RenewTime != nil {
			renewed = lease.Spec.RenewTime.Time
		}
		duration := leaseDurationSeconds
		if lease.Spec.LeaseDurationSeconds != nil {
			duration = *lease.Spec.LeaseDurationSeconds
		}
		if time.Since(renewed) < time.Duration(duration)*time.Second {
			return nil, errors.New("另一个节点迁移任务正在执行")
		}
	}
	lease.Spec.HolderIdentity = &holder
	lease.Spec.AcquireTime = &now
	lease.Spec.LeaseDurationSeconds = pointer(leaseDurationSeconds)
	lease.Spec.RenewTime = &now
	lease.Labels[labelKey] = e.State.ID
	if err := e.Client.Update(ctx, &lease); err != nil {
		return nil, err
	}
	return &lease, nil
}

func pointer[T any](value T) *T { return &value }

func (e *Engine) WithLease(ctx context.Context, run func(context.Context) error) error {
	lease, err := e.acquireLease(ctx)
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	finished := make(chan struct{})
	lost := make(chan error, 1) // One renewal failure; the operation owns and joins this goroutine.
	observer := e.Progress
	go func() {
		defer close(finished)
		ticker := time.NewTicker(leaseRenewInterval)
		defer ticker.Stop()
		lastRenewed := time.Now()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				requestCtx, stop := context.WithTimeout(runCtx, leaseRequestTimeout)
				err := e.renewLease(requestCtx, lease.UID, *lease.Spec.HolderIdentity)
				stop()
				if err != nil {
					if !leaseLostPermanently(err) && time.Since(lastRenewed) < leaseRenewGrace {
						e.logf("迁移锁续租失败，租约有效期内重试: %v", err)
						if runCtx.Err() == nil {
							emitObservation(observer, progress.Event{Level: progress.Warn, Kind: "message", Stage: "lease", Resource: leaseName, Message: "迁移锁续租请求失败，在租约有效期内重试", Err: err})
						} else {
							emitObservation(observer, progress.Event{Level: progress.Debug, Kind: "cause", Stage: "lease", Resource: leaseName, Message: "执行结束后续租请求已取消", Fields: map[string]string{"reason": "execution-canceled"}, Err: err})
						}
						continue
					}
					renewalErr := fmt.Errorf("迁移锁续租失败: %w", err)
					if runCtx.Err() == nil {
						emitObservation(observer, progress.Event{Level: progress.Debug, Kind: "cause", Stage: "lease", Resource: leaseName, Message: "迁移锁续租失败，取消本地执行；远程复制 Pod 可能仍在运行", Fields: map[string]string{"reason": "lease-lost"}, Err: renewalErr})
					} else {
						emitObservation(observer, progress.Event{Level: progress.Debug, Kind: "cause", Stage: "lease", Resource: leaseName, Message: "执行结束后续租请求已取消", Fields: map[string]string{"reason": "execution-canceled"}, Err: renewalErr})
					}
					lost <- renewalErr
					cancel()
					return
				}
				lastRenewed = time.Now()
			}
		}
	}()
	result := run(runCtx)
	cancel()
	<-finished
	select {
	case err := <-lost:
		result = errors.Join(result, err)
	default:
	}
	// Release must still run after Ctrl-C, but gets its own short bounded deadline.
	releaseCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), leaseRequestTimeout)
	defer stop()
	return errors.Join(result, e.releaseLease(releaseCtx, lease.UID, *lease.Spec.HolderIdentity))
}

func (e *Engine) renewLease(ctx context.Context, uid types.UID, holder string) error {
	var current coordinationv1.Lease
	if err := e.Client.Get(ctx, types.NamespacedName{Namespace: systemNamespace, Name: leaseName}, &current); err != nil {
		return err
	}
	if current.UID != uid || current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != holder {
		return errLeaseOwnershipLost
	}
	now := metav1.NewMicroTime(time.Now())
	current.Spec.RenewTime = &now
	return e.Client.Update(ctx, &current)
}

func (e *Engine) releaseLease(ctx context.Context, uid types.UID, holder string) error {
	var current coordinationv1.Lease
	err := e.Client.Get(ctx, types.NamespacedName{Namespace: systemNamespace, Name: leaseName}, &current)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.UID != uid || current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != holder {
		return nil
	}
	return e.Client.Delete(ctx, &current, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion}})
}
