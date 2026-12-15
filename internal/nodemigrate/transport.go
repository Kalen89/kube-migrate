package nodemigrate

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
)

// Host is the Node identity selected at planning time.
type Host struct {
	Name         string `json:"name"`
	IP           string `json:"ip"`
	IPV6         string `json:"ipv6,omitempty"`
	HostPath     string `json:"hostPath,omitempty"`
	Architecture string `json:"architecture"`
}

func (h Host) Addr() string {
	if h.IP != "" {
		return h.IP
	}
	return h.IPV6
}

func nodeHost(n *corev1.Node, o Options) (Host, error) {
	h := Host{Name: n.Name, Architecture: n.Status.NodeInfo.Architecture}
	if o.Pod == "" {
		h.HostPath = o.Nodes.root(n.Name)
	}
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeInternalIP && net.ParseIP(a.Address) != nil {
			if strings.Contains(a.Address, ":") {
				h.IPV6 = a.Address
			} else {
				h.IP = a.Address
			}
		}
	}
	if h.Addr() == "" {
		return h, fmt.Errorf("节点 %s 缺少 InternalIP", n.Name)
	}
	return h, nil
}

// readScanStderr drains the Pod log stream even when diagnostics exceed the buffer.
func readScanStderr(stream io.Reader, diagnostics *bytes.Buffer, report func(filesystem.ScanProgress)) {
	const maxDiagnosticBytes = 32 << 10
	reader := bufio.NewReader(stream)
	var fragmented bool
	for {
		line, err := reader.ReadSlice('\n')
		var event filesystem.ScanProgress
		if stamp, rest, ok := bytes.Cut(line, []byte(" ")); ok {
			if _, parseErr := time.Parse(time.RFC3339Nano, string(stamp)); parseErr == nil {
				line = rest
			}
		}
		complete := !fragmented && err != bufio.ErrBufferFull
		if complete && len(line) > 0 && json.Unmarshal(line, &event) == nil &&
			event.Kind == filesystem.ScanProgressKind && event.Version == filesystem.ScanProgressVersion {
			report(event)
		} else if remaining := maxDiagnosticBytes - diagnostics.Len(); remaining > 0 {
			diagnostics.Write(line[:min(len(line), remaining)])
		}
		fragmented = err == bufio.ErrBufferFull
		if err != nil && !fragmented {
			return
		}
	}
}

type diskSummary = filesystem.Summary

func (e *Engine) filesystem(ctx context.Context, node Host, path, mode string) (*diskSummary, error) {
	return e.scanFilesystem(ctx, node, path, mode, nil)
}

func (e *Engine) scanFilesystem(ctx context.Context, node Host, path, mode string, report func(filesystem.ScanProgress)) (*diskSummary, error) {
	if e.Hosts == nil {
		return nil, fmt.Errorf("卷扫描器未初始化")
	}
	limit := e.State.Options.CopyTimeout
	if limit <= 0 {
		limit = 12 * time.Hour
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	runner := e.Hosts

	var result string
	var err error
	if streaming, ok := runner.(filesystemProgressHost); ok && report != nil {
		result, err = streaming.FilesystemWithProgress(ctx, node, path, mode, report)
	} else {
		result, err = runner.Filesystem(ctx, node, path, mode)
	}
	if err != nil {
		return nil, err
	}
	var summary diskSummary
	if err := json.Unmarshal([]byte(result), &summary); err != nil {
		return nil, fmt.Errorf("节点 %s 文件系统摘要格式错误: %w", node.Addr(), err)
	}
	if summary.Version != filesystem.Version {
		return nil, errors.New("mover 扫描协议版本不匹配")
	}
	if mode != "free" && summary.Entries == 0 {
		return nil, errors.New("文件系统摘要缺少根目录条目")
	}
	if (mode == "digest" || mode == "tree") && !validDigest(&summary.Digest) {
		return nil, errors.New("文件系统摘要 SHA-256 无效")
	}
	if mode == "inventory" {
		if err := filesystem.ValidateInventory(&summary); err != nil {
			return nil, fmt.Errorf("节点 %s 文件系统 inventory 无效: %w", node.Addr(), err)
		}
	}
	return &summary, nil
}

func validDigest(d *Digest) bool {
	if d == nil || d.Entries == 0 || len(d.SHA256) != sha256HexLength {
		return false
	}
	_, err := hex.DecodeString(d.SHA256)
	return err == nil
}

// Preflight checks the migration contract without writing to business volumes.
func (e *Engine) Preflight(ctx context.Context) error {
	if err := CheckExecutionState(e.State); err != nil {
		return err
	}
	return e.preflightInstances(ctx)
}

func (e *Engine) checkSpace(ctx context.Context) error {
	type usage struct {
		needs                 filesystem.SpaceRequirements
		freeBytes, freeInodes uint64
		blockSize             uint64
	}
	filesystems := make(map[uint64]*usage)
	for _, w := range volumeViews(e.State) {
		if w.Volume == nil || !oneOf(w.Volume.Phase, phasePrepared, phasePrecopying, phasePrecopyReady, phaseStopping, phaseStopped) {
			continue
		}
		if w.Volume.TargetPV == nil {
			return fmt.Errorf("须先准备全部目标卷，再验证实际文件系统容量")
		}
		path, err := volumePath(&w.Volume.PV)
		if err != nil {
			return err
		}
		targetPath, err := volumePath(w.Volume.TargetPV)
		if err != nil {
			return err
		}
		result, available, err := e.inventoryVolumePair(ctx, path, targetPath)
		if err != nil {
			return err
		}
		srcBytes, srcEntries := result.Bytes, result.Entries
		w.Volume.SourceBytes = &srcBytes
		w.Volume.SourceEntries = &srcEntries
		needs, err := filesystem.RequiredSpace(result, available)
		if err != nil {
			return fmt.Errorf("计算 PVC %s/%s 剩余复制空间: %w", w.Namespace, w.Volume.PVC.Name, err)
		}
		group := filesystems[available.Device]
		if group == nil {
			group = &usage{freeBytes: available.FreeBytes, freeInodes: available.FreeInodes, blockSize: available.BlockSize}
			filesystems[available.Device] = group
		}
		if group.blockSize != available.BlockSize {
			return errors.New("相同目标文件系统的 allocation block size 改变")
		}
		group.freeBytes = min(group.freeBytes, available.FreeBytes)
		group.freeInodes = min(group.freeInodes, available.FreeInodes)
		if err := group.needs.Add(needs); err != nil {
			return err
		}
		e.logf("剩余复制空间 pvc=%s/%s growthBytes=%d scratchBytes=%d growthInodes=%d scratchInodes=%d", w.Namespace, w.Volume.PVC.Name, needs.GrowthBytes, needs.ScratchBytes, needs.GrowthInodes, needs.ScratchInodes)
	}
	for _, group := range filesystems {
		bytes, inodes, err := group.needs.Total()
		if err != nil {
			return err
		}
		if group.freeBytes < bytes || group.freeInodes < inodes {
			return fmt.Errorf("目标卷文件系统空间/inode 不足: 需要 %d 字节/%d 条目（含串行临时副本），可用 %d 字节/%d inode", bytes, inodes, group.freeBytes, group.freeInodes)
		}
	}
	return nil
}

func (e *Engine) inventoryVolumePair(ctx context.Context, sourcePath, targetPath string) (*diskSummary, *diskSummary, error) {
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type scanResult struct {
		index   int
		summary *diskSummary
		err     error
	}
	results := make(chan scanResult, 2)
	for i, scan := range []struct {
		host Host
		path string
	}{
		{e.State.SourceConfig, sourcePath},
		{e.State.TargetConfig, targetPath},
	} {
		go func() {
			summary, err := e.filesystem(scanCtx, scan.host, scan.path, "inventory")
			if err != nil {
				cancel()
			}
			results <- scanResult{index: i, summary: summary, err: err}
		}()
	}
	var scans [2]scanResult
	for range 2 {
		r := <-results
		scans[r.index] = r
	}
	if err := errors.Join(scans[0].err, scans[1].err); err != nil {
		return nil, nil, err
	}
	return scans[0].summary, scans[1].summary, nil
}
