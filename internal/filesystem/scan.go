//go:build linux || darwin

// Package filesystem implements read-only volume inspection for the node helper.
package filesystem

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

// Version distinguishes the canonical Go digest from the previous Python format.
const Version = 2

type Digest struct {
	SHA256  string `json:"sha256"`
	Entries uint64 `json:"entries"`
	Bytes   uint64 `json:"bytes"`
}

type Summary struct {
	Digest
	Version    int            `json:"version"`
	FreeBytes  uint64         `json:"freeBytes"`
	FreeInodes uint64         `json:"freeInodes"`
	Device     uint64         `json:"device"`
	BlockSize  uint64         `json:"blockSize"`
	Inventory  []FileMetadata `json:"inventory,omitempty"`
}

// Byte slices encode paths/links as base64, preserving even non-UTF-8 filenames.
type entry struct {
	Path   []byte `json:"path"`
	Type   uint32 `json:"type"`
	Mode   uint32 `json:"mode"`
	UID    uint32 `json:"uid"`
	GID    uint32 `json:"gid"`
	Size   int64  `json:"size,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
	Link   []byte `json:"link,omitempty"`
}

// Scan never writes or follows descendant symlinks. Content reads honor ctx.
// tree 与 digest 共用同一条规范记录链，但 tree 不读文件内容：sha256 一项为空，
// 因此链值仅由路径、类型、属主、权限、大小和符号链接目标决定。
func Scan(ctx context.Context, path, mode string) (*Summary, error) {
	return ScanWithProgress(ctx, path, mode, nil)
}

// ScanWithProgress reports bytes read while hashing regular files.
func ScanWithProgress(ctx context.Context, path, mode string, report func(ScanProgress)) (*Summary, error) {
	return scan(ctx, path, mode, report, nil)
}

func scan(ctx context.Context, path, mode string, report func(ScanProgress), collectEntry func(entry, *unix.Stat_t) error) (*Summary, error) {
	allowVanished := mode == "meta-manifest"
	metadataOnly := (allowVanished || mode == "final-meta-manifest") && collectEntry != nil
	validMode := mode == "probe" || mode == "digest" || mode == "free" || mode == "inventory" || mode == "tree" || metadataOnly
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || !validMode {
		return nil, errors.New("expected a normalized absolute path and probe/digest/free/inventory/tree mode")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return nil, err
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR || (path == "/" && mode != "free") {
		return nil, errors.New("expected an existing non-root volume directory (not a symlink)")
	}
	var disk unix.Statfs_t
	if err := unix.Statfs(path, &disk); err != nil {
		return nil, err
	}
	if disk.Bsize <= 0 || uint64(disk.Bavail) > ^uint64(0)/uint64(disk.Bsize) {
		return nil, errors.New("invalid or overflowing filesystem capacity")
	}
	result := &Summary{Version: Version, Device: uint64(st.Dev), FreeBytes: uint64(disk.Bavail) * uint64(disk.Bsize), FreeInodes: uint64(disk.Ffree), BlockSize: uint64(disk.Bsize)}
	if mode == "free" {
		return result, nil
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	chain := sha256.New()
	encoder := json.NewEncoder(chain)
	encoder.SetEscapeHTML(false)
	chainMode := mode == "digest" || mode == "tree"

	scanCtx, cancelScan := context.WithCancel(ctx)
	defer cancelScan()

	type orderedItem struct {
		entry entry
		meta  unix.Stat_t
		done  chan struct{}
		err   error
	}
	type hashJob struct {
		item *orderedItem
		name string
		meta unix.Stat_t
	}

	var (
		jobs          chan hashJob
		ordered       chan *orderedItem
		workersWG     sync.WaitGroup
		collectorDone chan error
		counters      *scanCounters
		readBytes     *atomic.Uint64
	)
	if report != nil && (mode == "digest" || metadataOnly) {
		counters = new(scanCounters)
		readBytes = &counters.bytes
		finish := counters.watch(report)
		defer finish()
	}
	if mode == "digest" {
		workers := min(max(runtime.GOMAXPROCS(0), 2), 8)
		jobs = make(chan hashJob, workers*2)
		ordered = make(chan *orderedItem, workers*4)
		collectorDone = make(chan error, 1)

		for range workers {
			workersWG.Add(1)
			go func() {
				defer workersWG.Done()
				buf := make([]byte, 1024*1024)
				for job := range jobs {
					sum, hashErr := hashFile(scanCtx, root, job.name, &job.meta, buf, readBytes)
					if hashErr != nil {
						job.item.err = hashErr
						cancelScan()
					} else {
						job.item.entry.SHA256 = sum
					}
					close(job.item.done)
				}
			}()
		}

		go func() {
			var firstErr error
			for item := range ordered {
				if item.done != nil {
					<-item.done
				}
				if firstErr != nil {
					continue
				}
				if item.err != nil {
					firstErr = item.err
					cancelScan()
					continue
				}
				if err := encoder.Encode(item.entry); err != nil {
					firstErr = err
					cancelScan()
					continue
				}
				if collectEntry != nil {
					if err := collectEntry(item.entry, &item.meta); err != nil {
						firstErr = err
						cancelScan()
					}
				}
			}
			collectorDone <- firstErr
		}()
	}

	handleEntryError := func(name string, dir fs.DirEntry, err error) error {
		if allowVanished && name != "." && errors.Is(err, fs.ErrNotExist) {
			// Prune a vanished directory so a new directory at the same path
			// cannot contribute children without a corresponding parent record.
			if dir != nil && dir.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		return err
	}
	walkErr := fs.WalkDir(root.FS(), ".", func(name string, dir fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return handleEntryError(name, dir, walkErr)
		}
		if err := scanCtx.Err(); err != nil {
			return err
		}
		absolute := filepath.Join(path, name)
		var metadata unix.Stat_t
		if err := unix.Lstat(absolute, &metadata); err != nil {
			return handleEntryError(name, dir, err)
		}
		if metadataOnly && (metadata.Dev != st.Dev || (name == "." && (metadata.Ino != st.Ino || uint32(metadata.Mode)&unix.S_IFMT != unix.S_IFDIR))) {
			return fmt.Errorf("%q: filesystem boundary or volume root changed", name)
		}
		unsupported, err := hasUnsupportedXattrs(absolute)
		if err != nil {
			return handleEntryError(name, dir, fmt.Errorf("list attributes %q: %w", name, err))
		}
		if unsupported {
			return fmt.Errorf("%q: extended attributes require a separate copy policy", name)
		}
		e := entry{Path: []byte(name), Type: uint32(metadata.Mode) & unix.S_IFMT, Mode: uint32(metadata.Mode) & 0o7777, UID: metadata.Uid, GID: metadata.Gid}
		switch e.Type {
		case unix.S_IFREG:
			if metadata.Nlink != 1 {
				return fmt.Errorf("%q: hard links require a separate copy policy", name)
			}
			if metadata.Size < 0 || ^uint64(0)-result.Bytes < uint64(metadata.Size) {
				return errors.New("invalid or overflowing volume size")
			}
			e.Size = metadata.Size
			result.Bytes += uint64(metadata.Size)
		case unix.S_IFLNK:
			link, err := root.Readlink(name)
			if err != nil {
				return handleEntryError(name, dir, err)
			}
			e.Link = []byte(link)
		case unix.S_IFDIR:
		default:
			return fmt.Errorf("%q: special files require a separate copy policy", name)
		}
		if result.Entries == ^uint64(0) {
			return errors.New("overflowing filesystem entry count")
		}
		result.Entries++
		if counters != nil {
			counters.entries.Add(1)
		}
		if mode == "inventory" {
			if metadata.Size < 0 || metadata.Blocks < 0 || uint64(metadata.Blocks) > ^uint64(0)/512 {
				return errors.New("invalid or overflowing file allocation")
			}
			result.Inventory = append(result.Inventory, FileMetadata{
				Path: []byte(name), Type: e.Type, Size: uint64(metadata.Size), AllocatedBytes: uint64(metadata.Blocks) * 512,
			})
		}
		if mode == "digest" {
			item := &orderedItem{entry: e, meta: metadata}
			if e.Type == unix.S_IFREG {
				item.done = make(chan struct{})
			}
			select {
			case ordered <- item:
			case <-scanCtx.Done():
				return scanCtx.Err()
			}
			if e.Type == unix.S_IFREG {
				select {
				case jobs <- hashJob{item: item, name: name, meta: metadata}:
				case <-scanCtx.Done():
					item.err = scanCtx.Err()
					close(item.done)
					return scanCtx.Err()
				}
			}
			return nil
		}
		if chainMode {
			return encoder.Encode(e)
		}
		if metadataOnly {
			return collectEntry(e, &metadata)
		}
		return nil
	})
	if mode == "digest" {
		if walkErr != nil {
			cancelScan()
		}
		close(jobs)
		workersWG.Wait()
		close(ordered)
		collectErr := <-collectorDone
		if collectErr != nil {
			return nil, collectErr
		}
	}
	if walkErr != nil {
		return nil, walkErr
	}
	if chainMode {
		result.SHA256 = hex.EncodeToString(chain.Sum(nil))
	}
	return result, nil
}

func hashFile(ctx context.Context, root *os.Root, name string, expected *unix.Stat_t, buffer []byte, readBytes *atomic.Uint64) (string, error) {
	file, err := root.OpenFile(name, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer file.Close()
	var before, after unix.Stat_t
	if err = unix.Fstat(int(file.Fd()), &before); err != nil {
		return "", err
	}
	if !sameFile(expected, &before) || uint32(before.Mode)&unix.S_IFMT != unix.S_IFREG {
		return "", fmt.Errorf("file %q changed before reading", name)
	}
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	var count int64
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, readErr := file.Read(buffer)
		if n > 0 {
			_, _ = hash.Write(buffer[:n])
			count += int64(n)
			if readBytes != nil {
				readBytes.Add(uint64(n))
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return "", readErr
		}
	}
	if err = unix.Fstat(int(file.Fd()), &after); err != nil {
		return "", err
	}
	final, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !sameFile(&before, &after) || count != before.Size || !info.ModTime().Equal(final.ModTime()) {
		return "", fmt.Errorf("file %q changed while reading", name)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func sameFile(a, b *unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Mode == b.Mode && a.Uid == b.Uid && a.Gid == b.Gid &&
		a.Size == b.Size && a.Nlink == b.Nlink && a.Mtim == b.Mtim && a.Ctim == b.Ctim
}

// hasUnsupportedXattrs ignores filesystems without xattr support and
// kernel-managed SELinux labels (security.selinux) which are standard on
// RHEL/CentOS/Rocky/Alma/openEuler/Kylin hosts and relabeled on destination.
func hasUnsupportedXattrs(path string) (bool, error) {
	size, err := unix.Llistxattr(path, nil)
	if err != nil {
		if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) {
			return false, nil
		}
		return false, err
	}
	if size == 0 {
		return false, nil
	}
	for range 2 {
		buf := make([]byte, size)
		n, err := unix.Llistxattr(path, buf)
		if err != nil {
			if errors.Is(err, unix.ERANGE) {
				size, err = unix.Llistxattr(path, nil)
				if err != nil {
					return false, err
				}
				continue
			}
			if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) {
				return false, nil
			}
			return false, err
		}
		return containsUnsupportedXattr(buf[:n]), nil
	}
	return false, unix.ERANGE
}

func containsUnsupportedXattr(raw []byte) bool {
	for _, entry := range bytes.Split(raw, []byte{0}) {
		if len(entry) == 0 || string(entry) == "security.selinux" {
			continue
		}
		return true
	}
	return false
}
