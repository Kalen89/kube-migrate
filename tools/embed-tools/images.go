package main

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/Kalen89/kube-migrate/internal/toolassets"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

type imagePin struct {
	reference     string
	arch          string
	manifest      string
	archiveSHA256 string
}

// Manifest digests pin upstream content. Archive digests also pin the exact
// reference and bytes to be embedded when building on a disconnected host.
var helperImages = []imagePin{
	{toolassets.DefaultHelperImage, "amd64", "b7f3d86d6e84fc17718c48bcde1450807faa2d56704205c697b4bd5df7b9e29f", "f2900722c5f24891323d18b670bc88ce70f28d250e05393925dd415f4b3e7ccd"},
	{toolassets.DefaultHelperImage, "arm64", "bd44eb136a95dcc8dc58995e43abc40a413f2e8e3d4a2aae6bccbe94686acb05", "6383f329ff7ba59d658dd50802c942aeb5fc732556065c71e88372adc7312f45"},
}

func fetchImages(ctx context.Context, directory, dockerHubMirror string) error {
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	for _, pin := range helperImages {
		archive := toolassets.ImageArchiveName(pin.arch, pin.reference)
		path := filepath.Join(directory, archive)
		if digest, err := archiveDigest(path); err == nil && digest == pin.archiveSHA256 {
			fmt.Printf("Verified %s (already present)\n", path)
			continue
		}
		if err := fetchImage(ctx, pin, path, dockerHubMirror); err != nil {
			return fmt.Errorf("准备 %s: %w", archive, err)
		}
	}
	return nil
}

func fetchImage(ctx context.Context, pin imagePin, path, dockerHubMirror string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	tag, err := name.NewTag(pin.reference)
	if err != nil {
		return err
	}
	// The Docker archive retains the configured runtime tag even though the
	// registry is queried by the immutable, platform-specific manifest digest.
	repository := tag.Context()
	if dockerHubMirror != "" {
		mirror, err := name.NewRegistry(dockerHubMirror)
		if err != nil {
			return fmt.Errorf("无效的 Docker Hub 镜像站: %w", err)
		}
		repository, err = name.NewRepository(mirror.Name()+"/"+repository.RepositoryStr(), name.StrictValidation)
		if err != nil {
			return err
		}
	}
	ref := repository.Digest("sha256:" + pin.manifest)
	image, err := remote.Image(ref, remote.WithContext(ctx))
	if err != nil {
		return err
	}
	config, err := image.ConfigFile()
	if err != nil {
		return err
	}
	if config.OS != "linux" || config.Architecture != pin.arch {
		return fmt.Errorf("镜像平台为 %s/%s，预期 linux/%s", config.OS, config.Architecture, pin.arch)
	}
	digest, err := publishArchive(path, pin.archiveSHA256, func(dst io.Writer) error {
		return tarball.Write(tag, image, dst)
	})
	if err != nil {
		return err
	}
	fmt.Printf("Prepared %s (sha256:%s)\n", path, digest)
	return nil
}

func stageImages(source, destination string) error {
	if err := os.MkdirAll(destination, 0755); err != nil {
		return err
	}
	for _, pin := range helperImages {
		name := toolassets.ImageArchiveName(pin.arch, pin.reference)
		path := filepath.Join(source, name)
		if err := stageImage(path, filepath.Join(destination, name), pin.archiveSHA256); err != nil {
			return fmt.Errorf("辅助镜像 %s: %w（先在可访问镜像仓库的构建机执行 make images）", path, err)
		}
	}
	for _, arch := range []string{"amd64", "arm64"} {
		file := toolassets.ImageArchiveName(arch, toolassets.DefaultMoverImage)
		path := filepath.Join(source, file)
		checksum, err := os.ReadFile(path + ".sha256")
		if err != nil {
			return fmt.Errorf("读取 mover 镜像校验文件: %w（在构建机执行 make mover-images）", err)
		}
		if _, err := readMoverArchive(path, arch); err != nil {
			return fmt.Errorf("%w（在构建机执行 make mover-images）", err)
		}
		if err := stageImage(path, filepath.Join(destination, file), strings.TrimSpace(string(checksum))); err != nil {
			return fmt.Errorf("准备 %s: %w", file, err)
		}
	}
	return nil
}

func stampMoverImages(directory string) error {
	for _, arch := range []string{"amd64", "arm64"} {
		path := filepath.Join(directory, toolassets.ImageArchiveName(arch, toolassets.DefaultMoverImage))
		image, err := readMoverArchive(path, arch)
		if err != nil {
			return err
		}
		if err := validateMoverExecutable(image, arch); err != nil {
			return fmt.Errorf("校验 mover 镜像 %s: %w", path, err)
		}
		digest, err := archiveDigest(path)
		if err != nil {
			return err
		}
		if err := os.WriteFile(path+".sha256", []byte(digest+"\n"), 0o644); err != nil {
			return err
		}
		fmt.Printf("Verified %s (sha256:%s)\n", path, digest)
	}
	return nil
}

func readMoverArchive(path, arch string) (v1.Image, error) {
	tag, err := name.NewTag(toolassets.DefaultMoverImage)
	if err != nil {
		return nil, err
	}
	image, err := tarball.ImageFromPath(path, &tag)
	if err != nil {
		return nil, fmt.Errorf("读取 mover 镜像 %s: %w", path, err)
	}
	config, err := image.ConfigFile()
	if err != nil {
		return nil, fmt.Errorf("读取 mover 镜像配置 %s: %w", path, err)
	}
	if config.OS != "linux" || config.Architecture != arch ||
		!slices.Equal(config.Config.Entrypoint, []string{"/usr/local/bin/kube-migrate-mover"}) {
		return nil, fmt.Errorf("mover 镜像 %s 的平台或入口不符合 linux/%s 约定", path, arch)
	}
	if err := moverproto.ValidateImage(config.Config.Labels); err != nil {
		return nil, fmt.Errorf("mover 镜像 %s: %w", path, err)
	}
	return image, nil
}

func validateMoverExecutable(image v1.Image, arch string) error {
	filesystem := mutate.Extract(image)
	defer filesystem.Close()
	archive := tar.NewReader(filesystem)
	const executablePath = "usr/local/bin/kube-migrate-mover"
	for {
		file, err := archive.Next()
		if errors.Is(err, io.EOF) {
			return errors.New("镜像未包含 mover 可执行文件")
		}
		if err != nil {
			return err
		}
		if strings.TrimPrefix(file.Name, "./") != executablePath {
			continue
		}
		if file.Typeflag != tar.TypeReg || file.Mode&0o111 == 0 || file.Size > 16<<20 {
			return errors.New("mover 可执行文件格式、大小或权限无效")
		}
		data, err := io.ReadAll(archive)
		if err != nil {
			return err
		}
		return toolassets.ValidateExecutable(data, arch)
	}
}

func stageImage(source, destination, expected string) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	_, err = publishArchive(destination, expected, func(dst io.Writer) error {
		_, err := io.Copy(dst, input)
		return err
	})
	return err
}

func publishArchive(path, expected string, write func(io.Writer) error) (string, error) {
	file, err := os.CreateTemp(filepath.Dir(path), ".image-*.tar")
	if err != nil {
		return "", err
	}
	defer os.Remove(file.Name())
	digest := sha256.New()
	if err := errors.Join(write(io.MultiWriter(file, digest)), file.Close()); err != nil {
		return "", err
	}
	value := hex.EncodeToString(digest.Sum(nil))
	if value != expected {
		return "", fmt.Errorf("归档 SHA-256 不匹配：预期 %s，实际 %s", expected, value)
	}
	return value, os.Rename(file.Name(), path)
}

func archiveDigest(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	digest := sha256.New()
	_, err = io.Copy(digest, file)
	return hex.EncodeToString(digest.Sum(nil)), err
}
