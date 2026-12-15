//go:build linux

package filesystem

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestFinalSyncExclusionsRetainBestMatchesAtLimits(t *testing.T) {
	for _, tc := range []struct {
		name, prefix string
		count        int
	}{
		{"rule count", "small-", maxFinalSyncFilterRules + 1},
		{"secret bytes", strings.Repeat("x", 2048), maxFinalSyncFilterBytes/2048 + 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items := make([]manifestExclude, 0, tc.count+1)
			for i := range tc.count {
				items = append(items, manifestExclude{path: []byte(fmt.Sprintf("%s%06d", tc.prefix, i)), size: 4})
			}
			items = append(items, manifestExclude{path: []byte("large"), size: 1 << 30})
			exclude, files, _ := buildManifestExclusions(items)
			if !bytes.HasPrefix(exclude, []byte("/large\x00")) ||
				files <= 1 || files > maxFinalSyncFilterRules ||
				files >= len(items) || len(exclude) > maxFinalSyncFilterBytes {
				t.Fatalf("filter lost the largest match or exceeded a budget: %d rules, %d filter bytes", files, len(exclude))
			}
		})
	}
}
