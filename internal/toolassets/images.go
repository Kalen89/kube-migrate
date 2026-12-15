package toolassets

import (
	"fmt"
	"io"
)

const (
	DefaultHelperImage = "docker.io/library/busybox:1.36.1"
	DefaultMoverImage  = "docker.io/hardys99/kube-migrate-mover:v0.4.0"
)

// ImageArchiveName ties the build and runtime to the same exact image references.
func ImageArchiveName(arch, reference string) string {
	if arch != "amd64" && arch != "arm64" {
		return ""
	}
	var role string
	switch reference {
	case DefaultHelperImage:
		role = "helper"
	case DefaultMoverImage:
		role = "mover"
	default:
		return ""
	}
	return "image-" + role + "-" + arch + ".tar"
}

func HasImage(arch, reference string) bool {
	return helperFiles != nil && ImageArchiveName(arch, reference) != ""
}

// OpenImage streams a single image without copying the archive to memory or disk.
func OpenImage(arch, reference string) (io.ReadCloser, error) {
	if helperFiles == nil {
		return nil, ErrUnavailable
	}
	name := ImageArchiveName(arch, reference)
	if name == "" {
		return nil, fmt.Errorf("没有内嵌镜像 %s (Linux %s)", reference, arch)
	}
	return helperFiles.Open("data/" + name)
}
