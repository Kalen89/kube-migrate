package nodemigrate

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFilesystemRejectsOldHelperProtocol(t *testing.T) {
	e, _, _ := fixture(t)
	e.Hosts = hostFunc(func(_ context.Context, _ Host, _ string) (string, error) {
		return `{"version":1,"entries":1,"sha256":"` + strings.Repeat("a", 64) + `"}`, nil
	})
	_, err := e.filesystem(t.Context(), e.State.SourceConfig, "/data", "digest")
	require.ErrorContains(t, err, "协议版本")
}
