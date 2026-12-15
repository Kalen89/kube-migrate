//go:build linux || darwin

package filesystem

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const MetaManifestVersion = 1

// MaxManifestBytes bounds metadata manifests and their artifacts.
const MaxManifestBytes = maxManifestBytes

type metaIdentity struct {
	Type      uint32 `json:"type"`
	Mode      uint32 `json:"mode"`
	UID       uint32 `json:"uid"`
	GID       uint32 `json:"gid"`
	Size      int64  `json:"size"`
	Ino       uint64 `json:"ino"`
	MtimeSec  int64  `json:"mtimeSec"`
	MtimeNsec int64  `json:"mtimeNsec"`
	CtimeSec  int64  `json:"ctimeSec"`
	CtimeNsec int64  `json:"ctimeNsec"`
}

type metaEntry struct {
	Path []byte `json:"path"`
	Link []byte `json:"link,omitempty"`
	metaIdentity
}

type metaFooter struct {
	Version            int    `json:"metaManifestVersion"`
	Device             uint64 `json:"device"`
	Entries            uint64 `json:"entries"`
	Bytes              uint64 `json:"bytes"`
	StartedAtUnixNano  int64  `json:"startedAtUnixNano"`
	FinishedAtUnixNano int64  `json:"finishedAtUnixNano"`
}

type metaRecord struct {
	Entry  *metaEntry  `json:"entry,omitempty"`
	Footer *metaFooter `json:"footer,omitempty"`
}

// WriteMetaManifest streams online volume metadata, skipping entries that vanish
// during inspection. It does not open regular files.
func WriteMetaManifest(ctx context.Context, root string, out io.Writer, report func(ScanProgress)) error {
	return writeMetaManifest(ctx, root, "meta-manifest", out, report)
}

// WriteFinalMetaManifest streams stopped-volume metadata and fails if an entry
// vanishes during inspection.
func WriteFinalMetaManifest(ctx context.Context, root string, out io.Writer, report func(ScanProgress)) error {
	return writeMetaManifest(ctx, root, "final-meta-manifest", out, report)
}

func writeMetaManifest(ctx context.Context, root, mode string, out io.Writer, report func(ScanProgress)) error {
	gz := gzip.NewWriter(out)
	enc := json.NewEncoder(&manifestWriter{out: gz, remaining: maxManifestBytes})
	started := time.Now().UnixNano()
	var entries uint64
	summary, err := scan(ctx, root, mode, report, func(e entry, st *unix.Stat_t) error {
		entries++
		if entries > ManifestEntryLimit {
			return ErrManifestLimit
		}
		return enc.Encode(metaRecord{Entry: &metaEntry{
			Path: e.Path, Link: e.Link,
			metaIdentity: metaIdentity{
				Type: e.Type, Mode: e.Mode, UID: e.UID, GID: e.GID, Size: e.Size, Ino: st.Ino,
				MtimeSec: st.Mtim.Sec, MtimeNsec: st.Mtim.Nsec, CtimeSec: st.Ctim.Sec, CtimeNsec: st.Ctim.Nsec,
			},
		}})
	})
	finished := time.Now().UnixNano()
	if err == nil {
		err = enc.Encode(metaRecord{Footer: &metaFooter{
			Version: MetaManifestVersion, Device: summary.Device, Entries: summary.Entries, Bytes: summary.Bytes,
			StartedAtUnixNano: started, FinishedAtUnixNano: finished,
		}})
	}
	return errors.Join(err, gz.Close())
}

// CleanMetaSet records files whose metadata stayed stable across an online copy.
type CleanMetaSet struct {
	Device                uint64
	AfterFinishedUnixNano int64
	Entries               map[string]metaIdentity
	Bytes                 uint64
}

type cleanMetaJSON struct {
	Device                uint64      `json:"device"`
	AfterFinishedUnixNano int64       `json:"afterFinishedUnixNano"`
	Entries               []metaEntry `json:"entries"`
	Bytes                 uint64      `json:"bytes"`
}

func (clean CleanMetaSet) MarshalJSON() ([]byte, error) {
	// Encode paths as bytes, just like manifests, to preserve non-UTF-8 names.
	entries := make([]metaEntry, 0, len(clean.Entries))
	for name, identity := range clean.Entries {
		entries = append(entries, metaEntry{Path: []byte(name), metaIdentity: identity})
	}
	return json.Marshal(cleanMetaJSON{
		Device: clean.Device, AfterFinishedUnixNano: clean.AfterFinishedUnixNano,
		Entries: entries, Bytes: clean.Bytes,
	})
}

func (clean *CleanMetaSet) UnmarshalJSON(data []byte) error {
	var value cleanMetaJSON
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if len(value.Entries) > ManifestEntryLimit {
		return ErrManifestLimit
	}
	if value.Entries == nil || value.AfterFinishedUnixNano <= 0 {
		return errors.New("invalid clean metadata set")
	}
	entries := make(map[string]metaIdentity, len(value.Entries))
	var total uint64
	for _, entry := range value.Entries {
		name := string(entry.Path)
		if !validMetaPath(name) || name == "." || entry.Type != unix.S_IFREG || entry.Size < 0 ||
			len(entry.Link) != 0 || !validMetaIdentity(entry.metaIdentity) {
			return fmt.Errorf("invalid clean metadata entry %q", name)
		}
		if _, duplicate := entries[name]; duplicate || ^uint64(0)-total < uint64(entry.Size) {
			return fmt.Errorf("duplicate clean metadata path or size overflow for %q", name)
		}
		entries[name] = entry.metaIdentity
		total += uint64(entry.Size)
	}
	if total != value.Bytes {
		return errors.New("invalid clean metadata byte total")
	}
	*clean = CleanMetaSet{
		Device: value.Device, AfterFinishedUnixNano: value.AfterFinishedUnixNano, Entries: entries, Bytes: total,
	}
	return nil
}

// CleanMetaArtifact ties sidecar evidence to one operation and its PVC/PV identities.
type CleanMetaArtifact struct {
	Version     int           `json:"version"`
	OperationID string        `json:"operationID"`
	Namespace   string        `json:"namespace"`
	PVCName     string        `json:"pvcName"`
	PVCUID      string        `json:"pvcUID"`
	SourcePVUID string        `json:"sourcePVUID"`
	TargetPVUID string        `json:"targetPVUID"`
	Clean       *CleanMetaSet `json:"clean"`
}

func (artifact CleanMetaArtifact) validate() error {
	if artifact.Version != MetaManifestVersion || artifact.OperationID == "" || artifact.Namespace == "" ||
		artifact.PVCName == "" || artifact.PVCUID == "" || artifact.SourcePVUID == "" || artifact.TargetPVUID == "" ||
		artifact.Clean == nil || artifact.Clean.AfterFinishedUnixNano <= 0 {
		return errors.New("invalid clean metadata artifact version or identity")
	}
	return nil
}

// SaveCleanMetaArtifact atomically replaces a private, gzip-compressed sidecar.
func SaveCleanMetaArtifact(path string, artifact CleanMetaArtifact) error {
	if err := artifact.validate(); err != nil {
		return err
	}
	data, err := json.Marshal(artifact)
	if err != nil {
		return err
	}
	if len(data) > maxManifestBytes {
		return ErrManifestLimit
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".fast-meta-*.gz")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	gz := gzip.NewWriter(f)
	_, writeErr := gz.Write(data)
	if err := errors.Join(writeErr, gz.Close(), f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// LoadCleanMetaArtifact reads and validates a bounded sidecar.
func LoadCleanMetaArtifact(path string) (*CleanMetaArtifact, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	packed := &io.LimitedReader{R: f, N: maxManifestBytes + 1<<20}
	stream := bufio.NewReader(packed)
	gz, err := gzip.NewReader(stream)
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	gz.Multistream(false)
	unpacked := &io.LimitedReader{R: gz, N: maxManifestBytes + 1}
	data, err := io.ReadAll(unpacked)
	if unpacked.N == 0 || packed.N == 0 {
		return nil, ErrManifestLimit
	}
	if err != nil {
		return nil, err
	}
	if _, err := stream.Peek(1); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected data after compressed clean metadata artifact")
	}
	var artifact CleanMetaArtifact
	if err := json.Unmarshal(data, &artifact); err != nil {
		return nil, err
	}
	if err := artifact.validate(); err != nil {
		return nil, err
	}
	return &artifact, nil
}

// BuildCleanMetaSet retains regular files unchanged across the first online copy
// and outside its start-time safety window, measured on the source host.
func BuildCleanMetaSet(ctx context.Context, before, after io.Reader, safetyMargin time.Duration) (*CleanMetaSet, error) {
	return mergeCleanMetaSet(ctx, nil, before, after, safetyMargin)
}

// MergeCleanMetaSet carries forward unchanged evidence and certifies newly stable
// files after a successful online copy that forced updates for unverified files.
func MergeCleanMetaSet(ctx context.Context, existing *CleanMetaSet, before, after io.Reader, safetyMargin time.Duration) (*CleanMetaSet, error) {
	if existing == nil {
		return BuildCleanMetaSet(ctx, before, after, safetyMargin)
	}
	return mergeCleanMetaSet(ctx, existing, before, after, safetyMargin)
}

func mergeCleanMetaSet(ctx context.Context, existing *CleanMetaSet, before, after io.Reader, safetyMargin time.Duration) (*CleanMetaSet, error) {
	if safetyMargin <= 0 {
		safetyMargin = 2 * time.Second
	}
	candidates := make(map[string]metaIdentity)
	first, err := readMetaManifest(ctx, before, func(name string, e metaEntry) {
		if e.Type == unix.S_IFREG && e.Size >= 0 {
			candidates[name] = e.metaIdentity
		}
	})
	if err != nil {
		return nil, fmt.Errorf("before metadata manifest: %w", err)
	}
	if existing != nil {
		if err := existing.validateSource(first); err != nil {
			return nil, err
		}
	}
	cutoff := time.Unix(0, first.StartedAtUnixNano-safetyMargin.Nanoseconds())
	clean := &CleanMetaSet{Device: first.Device, Entries: make(map[string]metaIdentity)}
	last, err := readMetaManifest(ctx, after, func(name string, e metaEntry) {
		if existing != nil {
			if old, ok := existing.Entries[name]; ok && old == e.metaIdentity {
				clean.Entries[name] = old
				clean.Bytes += uint64(old.Size)
				return
			}
		}
		if old, ok := candidates[name]; ok && old == e.metaIdentity &&
			beforeMetaCutoff(e.MtimeSec, e.MtimeNsec, cutoff) && beforeMetaCutoff(e.CtimeSec, e.CtimeNsec, cutoff) {
			clean.Entries[name] = old
			clean.Bytes += uint64(e.Size)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("after metadata manifest: %w", err)
	}
	if first.Device != last.Device {
		return nil, errors.New("source device changed between online metadata manifests")
	}
	if last.StartedAtUnixNano < first.FinishedAtUnixNano {
		return nil, errors.New("source host clock moved backwards between online metadata manifests")
	}
	clean.AfterFinishedUnixNano = last.FinishedAtUnixNano
	return clean, nil
}

func (clean *CleanMetaSet) validateSource(footer metaFooter) error {
	if clean == nil || clean.AfterFinishedUnixNano <= 0 {
		return errors.New("missing online precopy metadata evidence")
	}
	if footer.Device != clean.Device {
		return errors.New("source device changed after online precopy")
	}
	if footer.StartedAtUnixNano < clean.AfterFinishedUnixNano {
		return errors.New("source host clock moved backwards after online precopy")
	}
	return nil
}

// PlanOnlineMetaExclusions protects files that still match the online copy evidence.
// A successful plan can be empty. The caller must still force updates for all
// other files before using MergeCleanMetaSet.
func PlanOnlineMetaExclusions(ctx context.Context, clean *CleanMetaSet, before io.Reader) ([]byte, error) {
	if clean == nil {
		return nil, errors.New("missing online precopy metadata evidence")
	}
	var candidates []manifestExclude
	footer, err := readMetaManifest(ctx, before, func(name string, e metaEntry) {
		if old, ok := clean.Entries[name]; ok && old == e.metaIdentity &&
			e.Type == unix.S_IFREG && e.Size >= 0 && !strings.ContainsAny(name, "*?[\\") {
			candidates = append(candidates, manifestExclude{path: e.Path, size: uint64(e.Size)})
		}
	})
	if err != nil {
		return nil, fmt.Errorf("before metadata manifest: %w", err)
	}
	if err := clean.validateSource(footer); err != nil {
		return nil, err
	}
	exclude, _, _ := buildManifestExclusions(candidates)
	return exclude, nil
}

func beforeMetaCutoff(sec, nsec int64, cutoff time.Time) bool {
	return sec < cutoff.Unix() || (sec == cutoff.Unix() && nsec < int64(cutoff.Nanosecond()))
}

// FastFinalSyncPlan specifies the verified file exclusions for a stopped-source copy.
// Dirty counts include files that rsync must handle due to the filter limits.
type FastFinalSyncPlan struct {
	Exclude        []byte
	ExcludedFiles  int
	ExcludedBytes  uint64
	DirtyFiles     int
	DirtyBytes     uint64
	AlreadyAligned bool
}

// PlanFastFinalSync compares stopped metadata with the online copy evidence.
func PlanFastFinalSync(ctx context.Context, clean *CleanMetaSet, srcStopped, dstStopped io.Reader) (FastFinalSyncPlan, error) {
	if clean == nil || clean.AfterFinishedUnixNano <= 0 {
		return FastFinalSyncPlan{}, errors.New("missing first-copy metadata evidence")
	}
	target := make(map[string]metaEntry)
	dstFooter, err := readMetaManifest(ctx, dstStopped, func(name string, e metaEntry) {
		target[name] = e
	})
	if err != nil {
		return FastFinalSyncPlan{}, fmt.Errorf("stopped target metadata manifest: %w", err)
	}
	var candidates []manifestExclude
	var files int
	aligned := true
	srcFooter, err := readMetaManifest(ctx, srcStopped, func(name string, src metaEntry) {
		dst, found := target[name]
		// Compare mtimes at the seconds rsync preserves on the target.
		same := found && src.Type == dst.Type && src.Mode == dst.Mode && src.UID == dst.UID &&
			src.GID == dst.GID && src.MtimeSec == dst.MtimeSec
		if src.Type == unix.S_IFREG {
			files++
			old, verified := clean.Entries[name]
			same = same && src.Size >= 0 && verified && old == src.metaIdentity && src.Size == dst.Size
			if same && !strings.ContainsAny(name, "*?[\\") {
				candidates = append(candidates, manifestExclude{path: src.Path, size: uint64(src.Size)})
			}
		} else {
			same = same && bytes.Equal(src.Link, dst.Link)
		}
		aligned = aligned && same
	})
	if err != nil {
		return FastFinalSyncPlan{}, fmt.Errorf("stopped source metadata manifest: %w", err)
	}
	if err := clean.validateSource(srcFooter); err != nil {
		return FastFinalSyncPlan{}, err
	}
	if err := ctx.Err(); err != nil {
		return FastFinalSyncPlan{}, err
	}
	exclude, excludedFiles, excludedBytes := buildManifestExclusions(candidates)
	plan := FastFinalSyncPlan{
		Exclude: exclude, ExcludedFiles: excludedFiles, ExcludedBytes: excludedBytes,
		AlreadyAligned: aligned && srcFooter.Entries == dstFooter.Entries,
	}
	if !plan.AlreadyAligned {
		plan.DirtyFiles = files - excludedFiles
		plan.DirtyBytes = srcFooter.Bytes - excludedBytes
	}
	return plan, nil
}

func readMetaManifest(ctx context.Context, in io.Reader, accept func(string, metaEntry)) (metaFooter, error) {
	if err := ctx.Err(); err != nil {
		return metaFooter{}, err
	}
	packed := &io.LimitedReader{R: in, N: maxManifestBytes + 1<<20}
	stream := bufio.NewReader(packed)
	gz, err := gzip.NewReader(stream)
	if err != nil {
		return metaFooter{}, err
	}
	defer gz.Close()
	gz.Multistream(false)
	unpacked := &io.LimitedReader{R: gz, N: maxManifestBytes + 1}
	lines := bufio.NewScanner(unpacked)
	lines.Buffer(make([]byte, 4096), maxManifestRecord+1)
	seen := make(map[string]uint32)
	var totalBytes uint64
	var footer *metaFooter
	for lines.Scan() {
		if err := ctx.Err(); err != nil {
			return metaFooter{}, err
		}
		if footer != nil {
			return metaFooter{}, errors.New("unexpected record after metadata manifest footer")
		}
		var record metaRecord
		line := lines.Bytes()
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&record); err != nil {
			return metaFooter{}, err
		}
		if len(bytes.TrimSpace(line[dec.InputOffset():])) != 0 || (record.Entry == nil) == (record.Footer == nil) {
			return metaFooter{}, errors.New("invalid metadata manifest record")
		}
		if record.Footer != nil {
			footer = record.Footer
			continue
		}
		if len(seen) == ManifestEntryLimit {
			return metaFooter{}, ErrManifestLimit
		}
		e := *record.Entry
		name := string(e.Path)
		if err := validateMetaEntry(name, e, seen); err != nil {
			return metaFooter{}, err
		}
		if ^uint64(0)-totalBytes < uint64(e.Size) {
			return metaFooter{}, errors.New("metadata manifest file size overflow")
		}
		seen[name] = e.Type
		totalBytes += uint64(e.Size)
		accept(name, e)
	}
	if unpacked.N == 0 || packed.N == 0 || errors.Is(lines.Err(), bufio.ErrTooLong) {
		return metaFooter{}, ErrManifestLimit
	}
	if err := lines.Err(); err != nil {
		return metaFooter{}, err
	}
	if _, err := stream.Peek(1); !errors.Is(err, io.EOF) {
		return metaFooter{}, errors.New("unexpected data after compressed metadata manifest")
	}
	if footer == nil || footer.Version != MetaManifestVersion || len(seen) == 0 ||
		footer.Entries != uint64(len(seen)) || footer.Bytes != totalBytes {
		return metaFooter{}, errors.New("invalid metadata manifest footer or totals")
	}
	if footer.StartedAtUnixNano <= 0 || footer.FinishedAtUnixNano < footer.StartedAtUnixNano {
		return metaFooter{}, errors.New("invalid source or target host clock in metadata manifest")
	}
	return *footer, ctx.Err()
}

func validateMetaEntry(name string, e metaEntry, seen map[string]uint32) error {
	if !validMetaPath(name) || (len(seen) == 0) != (name == ".") ||
		(name == "." && e.Type != unix.S_IFDIR) || (name != "." && seen[path.Dir(name)] != unix.S_IFDIR) {
		return fmt.Errorf("invalid metadata manifest path %q", name)
	}
	if _, exists := seen[name]; exists {
		return fmt.Errorf("duplicate metadata manifest path %q", name)
	}
	if !validMetaIdentity(e.metaIdentity) {
		return fmt.Errorf("invalid metadata manifest timestamps, inode or mode for %q", name)
	}
	switch e.Type {
	case unix.S_IFREG:
		if e.Size >= 0 && len(e.Link) == 0 {
			return nil
		}
	case unix.S_IFDIR:
		if e.Size == 0 && len(e.Link) == 0 {
			return nil
		}
	case unix.S_IFLNK:
		if e.Size == 0 && len(e.Link) > 0 && bytes.IndexByte(e.Link, 0) < 0 {
			return nil
		}
	}
	return fmt.Errorf("invalid metadata manifest entry %q", name)
}

func validMetaPath(name string) bool {
	return name != "" && name != ".." && !strings.HasPrefix(name, "../") && !path.IsAbs(name) &&
		path.Clean(name) == name && strings.IndexByte(name, 0) < 0
}

func validMetaIdentity(identity metaIdentity) bool {
	return identity.Mode <= 0o7777 && identity.Ino != 0 &&
		identity.MtimeNsec >= 0 && identity.MtimeNsec < int64(time.Second) &&
		identity.CtimeNsec >= 0 && identity.CtimeNsec < int64(time.Second)
}
