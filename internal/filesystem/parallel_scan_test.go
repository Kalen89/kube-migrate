//go:build linux

package filesystem

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestParallelDigestMatchesSerialCanonicalOrder(t *testing.T) {
	dir := t.TempDir()
	for i := range 64 {
		sub := filepath.Join(dir, fmt.Sprintf("dir-%02d", i%8))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		payload := make([]byte, (i+1)*1024)
		for j := range payload {
			payload[j] = byte((i*31 + j) % 251)
		}
		if err := os.WriteFile(filepath.Join(sub, fmt.Sprintf("file-%03d.bin", i)), payload, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("file-000.bin", filepath.Join(dir, "dir-00", "latest")); err != nil {
		t.Fatal(err)
	}

	got, err := Scan(t.Context(), dir, "digest")
	if err != nil {
		t.Fatal(err)
	}
	want := serialReferenceDigest(t, dir)
	if got.SHA256 != want {
		t.Fatalf("parallel digest %s != serial reference %s", got.SHA256, want)
	}
	// Repeat scan must be deterministic.
	again, err := Scan(t.Context(), dir, "digest")
	if err != nil {
		t.Fatal(err)
	}
	if again.Digest != got.Digest {
		t.Fatalf("non-deterministic digest: %+v vs %+v", again.Digest, got.Digest)
	}
}

func serialReferenceDigest(t *testing.T, dir string) string {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	chain := sha256.New()
	enc := json.NewEncoder(chain)
	enc.SetEscapeHTML(false)
	buf := make([]byte, 1024*1024)
	err = fs.WalkDir(root.FS(), ".", func(name string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		var st unix.Stat_t
		if err := unix.Lstat(filepath.Join(dir, name), &st); err != nil {
			return err
		}
		e := entry{
			Path: []byte(name),
			Type: uint32(st.Mode) & unix.S_IFMT,
			Mode: uint32(st.Mode) & 0o7777,
			UID:  st.Uid,
			GID:  st.Gid,
		}
		switch e.Type {
		case unix.S_IFREG:
			e.Size = st.Size
			sum, err := hashFile(t.Context(), root, name, &st, buf, nil)
			if err != nil {
				return err
			}
			e.SHA256 = sum
		case unix.S_IFLNK:
			link, err := root.Readlink(name)
			if err != nil {
				return err
			}
			e.Link = []byte(link)
		}
		return enc.Encode(e)
	})
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(chain.Sum(nil))
}

func BenchmarkScanDigest(b *testing.B) {
	dir := b.TempDir()
	payload := make([]byte, 512*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	for i := range 32 {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("blob-%02d.dat", i)), payload, 0o600); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for range b.N {
		if _, err := Scan(b.Context(), dir, "digest"); err != nil {
			b.Fatal(err)
		}
	}
}
