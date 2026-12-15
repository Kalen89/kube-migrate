package images

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPushRequiresExplicitStdinPair(t *testing.T) {
	for _, flag := range []string{"--username=publisher", "--password-stdin"} {
		cmd := New()
		cmd.SetArgs([]string{"push", "--registry=reg.test/team", flag})
		cmd.SetOut(io.Discard)
		cmd.SetErr(io.Discard)
		require.ErrorContains(t, cmd.Execute(), "必须一起提供")
	}
}
