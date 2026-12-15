// Package toolassets exposes the immutable tools embedded by the release build.
package toolassets

import (
	"bytes"
	"debug/elf"
	"errors"
	"fmt"
	"io/fs"
)

var ErrUnavailable = errors.New("此构建未内嵌镜像，请使用 make build/release 产物")

var helperFiles fs.FS

func Available() bool { return helperFiles != nil }

// ValidateExecutable prevents a mislabeled payload from reaching a remote node.
func ValidateExecutable(data []byte, arch string) error {
	wanted, ok := map[string]elf.Machine{"amd64": elf.EM_X86_64, "arm64": elf.EM_AARCH64}[arch]
	if !ok {
		return fmt.Errorf("不支持工具架构 %q", arch)
	}
	file, err := elf.NewFile(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("辅助工具须为 Linux ELF: %w", err)
	}
	defer file.Close()
	if file.Class != elf.ELFCLASS64 || file.Machine != wanted {
		return fmt.Errorf("辅助工具 ELF 架构与 %s 不匹配", arch)
	}
	return nil
}
