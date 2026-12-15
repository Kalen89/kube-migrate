package toolassets

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExecutableArchitectureValidation(t *testing.T) {
	for _, arch := range []string{"amd64", "arm64"} {
		data := make([]byte, 64)
		copy(data, []byte{0x7f, 'E', 'L', 'F', 2, 1, 1})
		binary.LittleEndian.PutUint16(data[16:], 2)
		machine := uint16(62)
		if arch == "arm64" {
			machine = 183
		}
		binary.LittleEndian.PutUint16(data[18:], machine)
		binary.LittleEndian.PutUint32(data[20:], 1)
		binary.LittleEndian.PutUint16(data[52:], 64)
		require.NoError(t, ValidateExecutable(data, arch))
		other := "arm64"
		if arch == "arm64" {
			other = "amd64"
		}
		require.ErrorContains(t, ValidateExecutable(data, other), "架构")
		require.Error(t, ValidateExecutable(data, "mips"))
		data[4] = 1
		require.Error(t, ValidateExecutable(data, arch))
	}
	require.Error(t, ValidateExecutable([]byte("not ELF"), "amd64"))
}
