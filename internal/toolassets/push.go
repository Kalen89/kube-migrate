package toolassets

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/tarball"

	"github.com/Kalen89/kube-migrate/internal/moverproto"
)

// RegistryTag is shared by publication and planning. Never fall back to Docker
// Hub when a registry hostname was misspelled or omitted.
func RegistryTag(prefix, source string) (name.Tag, error) {
	prefix = strings.TrimSuffix(prefix, "/")
	host, _, _ := strings.Cut(prefix, "/")
	ref, err := name.NewTag(prefix+"/"+path.Base(source), name.StrictValidation)
	if err != nil || !strings.ContainsAny(host, ".:") || strings.ContainsAny(prefix, "@?#") ||
		path.Clean(prefix) != prefix || host == "." || host == ".." || strings.Contains(prefix, "://") {
		return name.Tag{}, errors.New("registry 必须包含明确的主机名和可选项目路径，例如 registry.example.com/migration，不能包含协议或凭据")
	}
	return ref, nil
}

func bundledIndex(source string) (v1.ImageIndex, error) {
	tag, err := name.NewTag(source)
	if err != nil {
		return nil, err
	}
	var entries []mutate.IndexAddendum
	for _, arch := range []string{"amd64", "arm64"} {
		img, err := tarball.Image(func() (io.ReadCloser, error) { return OpenImage(arch, source) }, &tag)
		if err != nil {
			return nil, fmt.Errorf("读取 %s/%s: %w", source, arch, err)
		}
		cfg, err := img.ConfigFile()
		if err != nil {
			return nil, err
		}
		if cfg.OS != "linux" || cfg.Architecture != arch {
			return nil, fmt.Errorf("内嵌镜像 %s 平台与 linux/%s 不符", source, arch)
		}
		if source == DefaultMoverImage {
			if err := moverproto.ValidateImage(cfg.Config.Labels); err != nil {
				return nil, err
			}
		}
		entries = append(entries, mutate.IndexAddendum{Add: img, Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: arch}}})
	}
	return mutate.AppendManifests(empty.Index, entries...), nil
}

// Reject the registry client's automatic plaintext fallback on private IPs.
type httpsOnly struct {
	insecureHost string
	insecure     *http.Transport
}

func (t httpsOnly) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, errors.New("推送镜像要求使用 HTTPS")
	}
	// Redirects and token endpoints on other hosts keep normal verification.
	if t.insecure != nil && strings.EqualFold(req.URL.Host, t.insecureHost) {
		return t.insecure.RoundTrip(req)
	}
	return remote.DefaultTransport.RoundTrip(req)
}

// PushImages streams both platforms from the executable. No daemon or upstream
// registry is involved. Check both destination tags before publishing either.
func PushImages(ctx context.Context, prefix string, auth authn.Authenticator, insecureSkipVerify bool, out io.Writer) error {
	var rt httpsOnly
	if insecureSkipVerify {
		rt.insecureHost, _, _ = strings.Cut(prefix, "/")
		rt.insecure = remote.DefaultTransport.(*http.Transport).Clone()
		rt.insecure.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true} // Explicit opt-in for this registry only.
		defer rt.insecure.CloseIdleConnections()
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithTransport(rt), remote.WithAuth(auth)}
	type upload struct {
		tag    name.Tag
		index  v1.ImageIndex
		digest v1.Hash
	}
	var pending []upload
	for _, source := range []string{DefaultHelperImage, DefaultMoverImage} {
		tag, err := RegistryTag(prefix, source)
		if err != nil {
			return err
		}
		idx, err := bundledIndex(source)
		if err != nil {
			return err
		}
		digest, err := idx.Digest()
		if err != nil {
			return err
		}
		exists, err := matchingTag(tag, digest, opts)
		if err != nil {
			return err
		}
		if exists {
			if _, err := fmt.Fprintf(out, "已存在 %s %s\n", tag, digest); err != nil {
				return err
			}
			continue
		}
		pending = append(pending, upload{tag, idx, digest})
	}
	for _, item := range pending {
		if err := remote.WriteIndex(item.tag, item.index, opts...); err != nil {
			return fmt.Errorf("推送 %s: %w", item.tag, err)
		}
		head, err := remote.Head(item.tag, opts...)
		if err != nil {
			return fmt.Errorf("回读 %s: %w", item.tag, err)
		}
		if head.Digest != item.digest {
			return fmt.Errorf("%s 回读摘要不一致", item.tag)
		}
		if _, err := fmt.Fprintf(out, "已推送 %s %s\n", item.tag, item.digest); err != nil {
			return err
		}
	}
	return nil
}

func matchingTag(tag name.Tag, digest v1.Hash, opts []remote.Option) (bool, error) {
	head, err := remote.Head(tag, opts...)
	if err != nil {
		var status *transport.Error
		if errors.As(err, &status) && status.StatusCode == http.StatusNotFound {
			return false, nil
		}
		return false, fmt.Errorf("检查目标镜像 %s: %w", tag, err)
	}
	if head.Digest != digest {
		return false, fmt.Errorf("%s 已有不同摘要的镜像，拒绝覆盖，请更换项目路径", tag)
	}
	return true, nil
}
