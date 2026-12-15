//go:build bundled && integration

package toolassets

import (
	"os"
	"testing"
)

func TestReleaseArchivesAgainstLocalRegistry(t *testing.T) {
	if !Available() {
		// Release archives are staged by make assets even on a non-Linux build host.
		helperFiles = os.DirFS(".")
		t.Cleanup(func() { helperFiles = nil })
	}
	exerciseRegistry(t)
}
