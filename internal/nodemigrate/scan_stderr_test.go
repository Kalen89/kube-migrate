package nodemigrate

import (
	"bytes"
	"strings"
	"testing"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
)

func TestReadScanStderrSeparatesProgressAndDrainsLongDiagnostics(t *testing.T) {
	stream := strings.NewReader("permission denied\n" + strings.Repeat("x", 64<<10) + "\n" +
		`{"kind":"scan-progress","version":1,"readBytes":4194304,"entries":7,"rateBps":2097152}` + "\n")
	var diagnostics bytes.Buffer
	var samples []filesystem.ScanProgress
	readScanStderr(stream, &diagnostics, func(s filesystem.ScanProgress) { samples = append(samples, s) })
	if len(samples) != 1 || samples[0].ReadBytes != 4194304 {
		t.Fatalf("received scan samples %+v", samples)
	}
	if diagnostics.Len() != 32<<10 || !strings.HasPrefix(diagnostics.String(), "permission denied\n") {
		t.Fatalf("diagnostic prefix missing or size not bounded: %d bytes", diagnostics.Len())
	}
}
