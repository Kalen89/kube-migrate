//go:build linux || darwin

package filesystem

import (
	"bytes"
	"cmp"
	"errors"
	"io"
	"slices"
)

const (
	ManifestEntryLimit = 500_000
	maxManifestBytes   = 128 << 20
	maxManifestRecord  = 64 << 10

	// Bound the Secret data and the number of rsync filter rules.
	maxFinalSyncFilterBytes = 512 << 10
	maxFinalSyncFilterRules = 20_000
	ManifestLimitExitCode   = 3
)

var ErrManifestLimit = errors.New("volume manifest exceeds its budget")

type manifestWriter struct {
	out       io.Writer
	remaining int
}

func (w *manifestWriter) Write(p []byte) (int, error) {
	if len(p) > maxManifestRecord || len(p) > w.remaining {
		return 0, ErrManifestLimit
	}
	n, err := w.out.Write(p)
	w.remaining -= n
	return n, err
}

type manifestExclude struct {
	path []byte
	size uint64
}

func buildManifestExclusions(candidates []manifestExclude) (exclude []byte, files int, size uint64) {
	// Prefer larger unchanged files when all paths cannot fit in the Secret.
	slices.SortFunc(candidates, func(a, b manifestExclude) int {
		if bySize := cmp.Compare(b.size, a.size); bySize != 0 {
			return bySize
		}
		return bytes.Compare(a.path, b.path)
	})
	for _, item := range candidates {
		if files == maxFinalSyncFilterRules {
			break
		}
		if len(exclude)+len(item.path)+2 > maxFinalSyncFilterBytes {
			continue
		}
		exclude = append(exclude, '/')
		exclude = append(exclude, item.path...)
		exclude = append(exclude, 0)
		files++
		size += item.size
	}
	return exclude, files, size
}
