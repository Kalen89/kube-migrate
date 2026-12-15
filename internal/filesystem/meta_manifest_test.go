//go:build linux || darwin

package filesystem

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func testMetaFile(name string, size int64) metaEntry {
	return metaEntry{Path: []byte(name), metaIdentity: metaIdentity{
		Type: unix.S_IFREG, Mode: 0o600, UID: 42, GID: 43, Size: size, Ino: 2,
		MtimeSec: 7, MtimeNsec: 123, CtimeSec: 7, CtimeNsec: 456,
	}}
}

func testMetaRoot() metaEntry {
	return metaEntry{Path: []byte("."), metaIdentity: metaIdentity{Type: unix.S_IFDIR, Mode: 0o700, Ino: 1}}
}

func testMetaManifest(t *testing.T, device uint64, start int64, entries ...metaEntry) *bytes.Reader {
	t.Helper()
	root := testMetaRoot()
	footer := metaFooter{Version: MetaManifestVersion, Device: device, StartedAtUnixNano: start,
		FinishedAtUnixNano: start + 1, Entries: uint64(len(entries) + 1)}
	records := []metaRecord{{Entry: &root}}
	for _, entry := range entries {
		footer.Bytes += uint64(entry.Size)
		records = append(records, metaRecord{Entry: &entry})
	}
	return bytes.NewReader(encodeTestMetaRecords(t, append(records, metaRecord{Footer: &footer})...))
}

func encodeTestMetaRecords(t *testing.T, records ...metaRecord) []byte {
	t.Helper()
	var buffer bytes.Buffer
	gz := gzip.NewWriter(&buffer)
	enc := json.NewEncoder(gz)
	for _, record := range records {
		require.NoError(t, enc.Encode(record))
	}
	require.NoError(t, gz.Close())
	return buffer.Bytes()
}

const testMetaStart int64 = 10_000_000_500

func TestBuildCleanMetaSetRequiresStableIdentityAndOldTimestamps(t *testing.T) {
	cold := testMetaFile("cold", 5)
	cold.CtimeSec, cold.CtimeNsec = 8, 499 // One nanosecond before the default cutoff.
	atCutoff := testMetaFile("cutoff-mtime", 7)
	atCutoff.MtimeSec, atCutoff.MtimeNsec = 8, 500
	recent := testMetaFile("cutoff-ctime", 7)
	recent.CtimeSec, recent.CtimeNsec = 8, 501
	rewritten := testMetaFile("rewritten", 7)
	afterRewrite := rewritten
	afterRewrite.CtimeNsec++ // The caller restored mtime after a same-size rewrite.
	replaced := testMetaFile("replaced", 7)
	afterReplace := replaced
	afterReplace.Ino++
	empty := testMetaFile("empty", 0)
	before := testMetaManifest(t, 1, testMetaStart, cold, atCutoff, recent, rewritten, replaced, empty, testMetaFile("deleted", 7))
	after := testMetaManifest(t, 1, testMetaStart+1, cold, atCutoff, recent, afterRewrite, afterReplace, empty, testMetaFile("created", 7))
	clean, err := BuildCleanMetaSet(t.Context(), before, after, 0)
	require.NoError(t, err)
	require.Equal(t, map[string]metaIdentity{"cold": cold.metaIdentity, "empty": empty.metaIdentity}, clean.Entries)
	require.Equal(t, uint64(5), clean.Bytes)
	require.Equal(t, testMetaStart+2, clean.AfterFinishedUnixNano)
}

func TestPlanFastFinalSyncExcludesStableFilesAndCountsRemainingFiles(t *testing.T) {
	cold := testMetaFile("keep\nfile", 5)
	large := testMetaFile("large", 20)
	glob := testMetaFile("looks[like]glob", 7)
	rewritten := testMetaFile("rewritten", 9)
	empty := testMetaFile("empty", 0)
	before := []metaEntry{cold, large, glob, rewritten, empty}
	clean, err := BuildCleanMetaSet(t.Context(), testMetaManifest(t, 1, testMetaStart, before...),
		testMetaManifest(t, 1, testMetaStart+1, before...), 0)
	require.NoError(t, err)
	srcRewrite := rewritten
	srcRewrite.CtimeNsec++
	dstCold := cold
	dstCold.Ino, dstCold.MtimeNsec, dstCold.CtimeSec = 12, 0, 20
	src := testMetaManifest(t, 1, testMetaStart+2, cold, large, glob, srcRewrite, empty)
	dst := testMetaManifest(t, 2, 1, dstCold, large, glob, rewritten, empty)
	plan, err := PlanFastFinalSync(t.Context(), clean, src, dst)
	require.NoError(t, err)
	require.Equal(t, FastFinalSyncPlan{Exclude: []byte("/large\x00/keep\nfile\x00/empty\x00"),
		ExcludedFiles: 3, ExcludedBytes: 25, DirtyFiles: 2, DirtyBytes: 16}, plan)
}

func TestPlanFastFinalSyncDetectsDirectoryAndSymlinkMtimeChanges(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind uint32
		link []byte
	}{
		{name: "empty directory", kind: unix.S_IFDIR},
		{name: "symlink", kind: unix.S_IFLNK, link: []byte("target")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := metaEntry{Path: []byte("entry"), Link: tc.link, metaIdentity: metaIdentity{
				Type: tc.kind, Mode: 0o700, Ino: 2, MtimeSec: 7, MtimeNsec: 123,
			}}
			dst := src
			dst.MtimeNsec = 0
			clean := &CleanMetaSet{Device: 1, AfterFinishedUnixNano: testMetaStart}
			plan, err := PlanFastFinalSync(t.Context(), clean,
				testMetaManifest(t, 1, testMetaStart, src), testMetaManifest(t, 2, 1, dst))
			require.NoError(t, err)
			require.True(t, plan.AlreadyAligned)

			dst.MtimeSec--
			plan, err = PlanFastFinalSync(t.Context(), clean,
				testMetaManifest(t, 1, testMetaStart, src), testMetaManifest(t, 2, 1, dst))
			require.NoError(t, err)
			require.False(t, plan.AlreadyAligned)
		})
	}
}

func TestMergeCleanMetaSetPromotesAndPrunesAcrossRounds(t *testing.T) {
	steady := testMetaFile("steady", 5)
	changed := testMetaFile("changed", 7)
	changing := testMetaFile("changing", 11)
	deleted := testMetaFile("deleted", 3)
	empty := testMetaFile("empty", 0)
	hot := testMetaFile("hot", 9)
	atCutoff := testMetaFile("cutoff", 1)
	atCutoff.CtimeSec, atCutoff.CtimeNsec = 9, 500
	first := []metaEntry{steady, changed, changing, deleted}
	ctx := t.Context()
	clean, err := MergeCleanMetaSet(ctx, nil, testMetaManifest(t, 1, testMetaStart, first...),
		testMetaManifest(t, 1, testMetaStart+1, first...), 0)
	require.NoError(t, err)

	secondStart := testMetaStart + int64(time.Second)
	changed.CtimeNsec++
	changing.CtimeNsec++
	before := testMetaManifest(t, 1, secondStart, steady, changed, changing, empty, hot, atCutoff)
	excludes, err := PlanOnlineMetaExclusions(ctx, clean, before)
	require.NoError(t, err)
	require.Equal(t, []byte("/steady\x00"), excludes)
	_, err = before.Seek(0, 0)
	require.NoError(t, err)
	hot.CtimeNsec++
	changing.CtimeNsec++
	after := testMetaManifest(t, 1, secondStart+1, steady, changed, changing, empty, hot, atCutoff)
	merged, err := MergeCleanMetaSet(ctx, clean, before, after, 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, map[string]metaIdentity{
		"steady": steady.metaIdentity, "changed": changed.metaIdentity, "empty": empty.metaIdentity,
	}, merged.Entries)
	require.Equal(t, uint64(12), merged.Bytes)
	require.Equal(t, secondStart+2, merged.AfterFinishedUnixNano)
	require.Len(t, clean.Entries, 4)

	third := []metaEntry{steady, changed, empty}
	merged, err = MergeCleanMetaSet(ctx, merged, testMetaManifest(t, 1, secondStart+2, third...),
		testMetaManifest(t, 1, secondStart+3, third...), 0)
	require.NoError(t, err)
	require.Contains(t, merged.Entries, "changed")
	require.Equal(t, uint64(12), merged.Bytes)
}

func TestOnlineMetaExclusionsPrioritizeLargeFilesWithinBudget(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pathPrefix string
		ruleLimit  bool
	}{
		{name: "rule limit", ruleLimit: true},
		{name: "byte limit", pathPrefix: strings.Repeat("x", 30)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			large := testMetaFile("large", 100)
			entries := []metaEntry{large}
			clean := &CleanMetaSet{
				Device: 1, AfterFinishedUnixNano: testMetaStart, Bytes: 100,
				Entries: map[string]metaIdentity{"large": large.metaIdentity},
			}
			for i := range maxFinalSyncFilterRules {
				empty := testMetaFile(fmt.Sprintf("%s%05d", tc.pathPrefix, i), 0)
				entries = append(entries, empty)
				clean.Entries[string(empty.Path)] = empty.metaIdentity
			}
			excludes, err := PlanOnlineMetaExclusions(t.Context(), clean, testMetaManifest(t, 1, testMetaStart+1, entries...))
			require.NoError(t, err)
			require.True(t, bytes.HasPrefix(excludes, []byte("/large\x00")))
			require.NotContains(t, string(excludes), "/"+tc.pathPrefix+"19999\x00")
			if tc.ruleLimit {
				require.Equal(t, maxFinalSyncFilterRules, bytes.Count(excludes, []byte{0}))
			} else {
				require.LessOrEqual(t, len(excludes), maxFinalSyncFilterBytes)
				require.Less(t, maxFinalSyncFilterBytes-len(excludes), len(tc.pathPrefix)+7)
			}
		})
	}
}

func TestCleanMetaArtifactRoundTrip(t *testing.T) {
	file := testMetaFile("nested/\xff", 0)
	artifact := CleanMetaArtifact{
		Version: MetaManifestVersion, OperationID: "operation", Namespace: "app",
		PVCName: "data", PVCUID: "pvc", SourcePVUID: "source", TargetPVUID: "target",
		Clean: &CleanMetaSet{Device: 1, AfterFinishedUnixNano: testMetaStart,
			Entries: map[string]metaIdentity{string(file.Path): file.metaIdentity}},
	}
	path := filepath.Join(t.TempDir(), "state.fast-meta.gz")
	require.NoError(t, SaveCleanMetaArtifact(path, artifact))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	first, err := LoadCleanMetaArtifact(path)
	require.NoError(t, err)
	require.Equal(t, &artifact, first)
	artifact.Clean.Entries = map[string]metaIdentity{}
	require.NoError(t, SaveCleanMetaArtifact(path, artifact))
	second, err := LoadCleanMetaArtifact(path)
	require.NoError(t, err)
	require.Equal(t, &artifact, second)

	valid, err := os.ReadFile(path)
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "truncated gzip", data: valid[:len(valid)-4]},
		{name: "extra gzip member", data: append(bytes.Clone(valid), valid...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, tc.data, 0o600))
			_, err := LoadCleanMetaArtifact(path)
			require.Error(t, err)
		})
	}
}

func TestPlanFastFinalSyncRequiresAllEntriesToSkipRsync(t *testing.T) {
	file := testMetaFile("file", 5)
	link := metaEntry{Path: []byte("link"), Link: []byte("file"), metaIdentity: metaIdentity{Type: unix.S_IFLNK, Mode: 0o777, Ino: 3}}
	clean, err := BuildCleanMetaSet(t.Context(), testMetaManifest(t, 1, testMetaStart, file, link),
		testMetaManifest(t, 1, testMetaStart+1, file, link), 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		edit  func(*metaEntry, *metaEntry)
		extra []metaEntry
	}{
		{name: "matches"},
		{name: "target mtime second differs", edit: func(f, _ *metaEntry) { f.MtimeSec++ }},
		{name: "target owner differs", edit: func(f, _ *metaEntry) { f.UID++ }},
		{name: "symlink target differs", edit: func(_, l *metaEntry) { l.Link = []byte("other") }},
		{name: "extra target file", extra: []metaEntry{testMetaFile("extra", 0)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst, dstLink := file, link
			if tc.edit != nil {
				tc.edit(&dst, &dstLink)
			}
			plan, err := PlanFastFinalSync(t.Context(), clean, testMetaManifest(t, 1, testMetaStart+2, file, link),
				testMetaManifest(t, 2, 1, append([]metaEntry{dst, dstLink}, tc.extra...)...))
			require.NoError(t, err)
			require.Equal(t, tc.name == "matches", plan.AlreadyAligned)
		})
	}
}

func TestMetaManifestsRejectDeviceAndClockDrift(t *testing.T) {
	existing := &CleanMetaSet{Device: 1, AfterFinishedUnixNano: testMetaStart + 1}
	for _, tc := range []struct {
		name, want string
		device     uint64
		start      int64
	}{
		{"device", "device changed", 2, testMetaStart + 2},
		{"clock overlap", "clock moved backwards", 1, testMetaStart},
		{"clock zero", "invalid source or target host clock", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := BuildCleanMetaSet(t.Context(), testMetaManifest(t, 1, testMetaStart),
				testMetaManifest(t, tc.device, tc.start), 0)
			require.ErrorContains(t, err, tc.want)
			_, err = MergeCleanMetaSet(t.Context(), existing, testMetaManifest(t, tc.device, tc.start),
				testMetaManifest(t, 1, testMetaStart+3), 0)
			require.ErrorContains(t, err, tc.want)
			_, err = PlanOnlineMetaExclusions(t.Context(), existing, testMetaManifest(t, tc.device, tc.start))
			require.ErrorContains(t, err, tc.want)
			_, err = PlanFastFinalSync(t.Context(), &CleanMetaSet{Device: 1, AfterFinishedUnixNano: testMetaStart + 1},
				testMetaManifest(t, tc.device, tc.start), testMetaManifest(t, 3, 1))
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestReadMetaManifestRejectsInvalidRecordsAndIncompleteStreams(t *testing.T) {
	root := testMetaRoot()
	file := testMetaFile("file", 5)
	footer := metaFooter{Version: MetaManifestVersion, Device: 1, Entries: 2, Bytes: 5,
		StartedAtUnixNano: testMetaStart, FinishedAtUnixNano: testMetaStart + 1}
	valid := encodeTestMetaRecords(t, metaRecord{Entry: &root}, metaRecord{Entry: &file}, metaRecord{Footer: &footer})
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"missing footer", encodeTestMetaRecords(t, metaRecord{Entry: &root})},
		{"invalid footer totals", encodeTestMetaRecords(t, metaRecord{Entry: &root}, metaRecord{Footer: &footer})},
		{"extra record", encodeTestMetaRecords(t, metaRecord{Entry: &root}, metaRecord{Entry: &file}, metaRecord{Footer: &footer}, metaRecord{Entry: &file})},
		{"duplicate path", encodeTestMetaRecords(t, metaRecord{Entry: &root}, metaRecord{Entry: &file}, metaRecord{Entry: &file}, metaRecord{Footer: &footer})},
		{"unsafe path", encodeTestMetaRecords(t, metaRecord{Entry: &root}, metaRecord{Entry: ptrMetaEntry(testMetaFile("../data", 5))}, metaRecord{Footer: &footer})},
		{"truncated gzip", valid[:len(valid)-4]},
		{"trailing gzip member", append(bytes.Clone(valid), encodeTestMetaRecords(t)...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := readMetaManifest(t.Context(), bytes.NewReader(tc.data), func(string, metaEntry) {})
			require.Error(t, err)
		})
	}
}

func ptrMetaEntry(e metaEntry) *metaEntry { return &e }

func TestSameFileDetectsCtimeChange(t *testing.T) {
	before := unix.Stat_t{Dev: 1, Ino: 2, Size: 4, Nlink: 1}
	after := before
	after.Ctim.Nsec++
	require.False(t, sameFile(&before, &after))
}
