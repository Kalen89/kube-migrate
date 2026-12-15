package toolassets

import (
	"bytes"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/moverproto"
)

func TestRegistryTag(t *testing.T) {
	for _, prefix := range []string{"", "project", "registry/project", "https://reg.test/team", "reg.test/../team", "reg.test:5000//team", "me:secret@reg.test/project", "reg.test/team:v1", "reg.test/a?b"} {
		_, err := RegistryTag(prefix, DefaultMoverImage)
		require.Error(t, err, prefix)
	}
	ref, err := RegistryTag("registry.example.com:5000/a/b/", DefaultHelperImage)
	require.NoError(t, err)
	require.Equal(t, "registry.example.com:5000/a/b/busybox:1.36.1", ref.String())
}

func TestPushImages(t *testing.T) {
	fs := usePushTestArchives(t)
	exerciseRegistry(t)
	delete(fs, "data/"+ImageArchiveName("arm64", DefaultMoverImage))
	_, err := bundledIndex(DefaultMoverImage)
	require.Error(t, err)
}

func usePushTestArchives(t *testing.T) fstest.MapFS {
	t.Helper()
	// Use small local Docker archives on a clean checkout.
	old := helperFiles
	t.Cleanup(func() { helperFiles = old })
	fs := fstest.MapFS{}
	for _, source := range []string{DefaultHelperImage, DefaultMoverImage} {
		tag, err := name.NewTag(source)
		require.NoError(t, err)
		for _, arch := range []string{"amd64", "arm64"} {
			cfg := &v1.ConfigFile{Architecture: arch, OS: "linux", RootFS: v1.RootFS{Type: "layers"}}
			if source == DefaultMoverImage {
				cfg.Config.Labels = map[string]string{moverproto.ProtocolLabel: moverproto.ProtocolVersion, moverproto.TransportLabel: moverproto.TransportMTLS}
			}
			img, err := mutate.ConfigFile(empty.Image, cfg)
			require.NoError(t, err)
			var buf bytes.Buffer
			require.NoError(t, tarball.Write(tag, img, &buf))
			fs["data/"+ImageArchiveName(arch, source)] = &fstest.MapFile{Data: buf.Bytes()}
		}
	}
	helperFiles = fs
	return fs
}

func exerciseRegistry(t *testing.T) {
	t.Helper()
	reg := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	auth := &authn.Basic{Username: "local", Password: "test-only-password"}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pw, ok := r.BasicAuth()
		if !ok || user != auth.Username || pw != auth.Password {
			w.Header().Set("WWW-Authenticate", `Basic realm="local"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		reg.ServeHTTP(w, r)
	}))
	defer srv.Close()
	prefix := strings.TrimPrefix(srv.URL, "https://") + "/airgap"
	rt := srv.Client().Transport
	var out bytes.Buffer
	require.ErrorContains(t, PushImages(t.Context(), prefix, auth, false, &out), "x509")
	err := PushImages(t.Context(), prefix, authn.Anonymous, true, &out)
	require.Error(t, err)
	require.NoError(t, PushImages(t.Context(), prefix, auth, true, &out))
	require.Equal(t, 2, strings.Count(out.String(), "已推送"))
	require.NoError(t, PushImages(t.Context(), prefix, auth, true, &out))
	require.Equal(t, 2, strings.Count(out.String(), "已存在"))
	require.NotContains(t, out.String(), auth.Password)
	require.ErrorContains(t, PushImages(t.Context(), prefix, auth, false, &out), "x509", "opt-in must not affect subsequent pushes")
	opts := []remote.Option{remote.WithTransport(rt), remote.WithAuth(auth), remote.WithContext(t.Context())}
	for _, source := range []string{DefaultHelperImage, DefaultMoverImage} {
		tag, err := RegistryTag(prefix, source)
		require.NoError(t, err)
		idx, err := remote.Index(tag, opts...)
		require.NoError(t, err)
		manifests, err := idx.IndexManifest()
		require.NoError(t, err)
		require.Len(t, manifests.Manifests, 2)
		for i, arch := range []string{"amd64", "arm64"} {
			desc := manifests.Manifests[i]
			require.Equal(t, arch, desc.Platform.Architecture)
			require.Equal(t, "linux", desc.Platform.OS)
			img, err := idx.Image(desc.Digest)
			require.NoError(t, err)
			cfg, err := img.ConfigFile()
			require.NoError(t, err)
			require.Equal(t, arch, cfg.Architecture)
			if source == DefaultMoverImage {
				require.NoError(t, moverproto.ValidateImage(cfg.Config.Labels))
			}
		}
	}
	// A collision on the second tag must prevent writing the first one.
	conflict := prefix + "/other"
	mover, err := RegistryTag(conflict, DefaultMoverImage)
	require.NoError(t, err)
	require.NoError(t, remote.Write(mover, empty.Image, opts...))
	require.ErrorContains(t, PushImages(t.Context(), conflict, auth, true, &out), "拒绝覆盖")
	helper, err := RegistryTag(conflict, DefaultHelperImage)
	require.NoError(t, err)
	_, err = remote.Head(helper, opts...)
	require.Error(t, err)
}

func TestPushImagesWritesTaggedIndexesAndPropagatesOutputErrors(t *testing.T) {
	usePushTestArchives(t)
	reg := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	var mu sync.Mutex
	var indexPaths []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mediaType := types.MediaType(r.Header.Get("Content-Type"))
		if r.Method == http.MethodPut && mediaType.IsIndex() {
			mu.Lock()
			indexPaths = append(indexPaths, r.URL.Path)
			mu.Unlock()
			if r.Header.Get("If-None-Match") != "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		reg.ServeHTTP(w, r)
	}))
	defer srv.Close()
	prefix := strings.TrimPrefix(srv.URL, "https://") + "/test"
	opts := []remote.Option{remote.WithTransport(srv.Client().Transport), remote.WithContext(t.Context())}
	outputErr := errors.New("cannot write output")
	out := registryErrorWriter{err: outputErr}
	require.ErrorIs(t, PushImages(t.Context(), prefix, authn.Anonymous, true, out), outputErr)

	helper, err := RegistryTag(prefix, DefaultHelperImage)
	require.NoError(t, err)
	_, err = remote.Head(helper, opts...)
	require.NoError(t, err, "successful push must have been read back before emitting output")
	mover, err := RegistryTag(prefix, DefaultMoverImage)
	require.NoError(t, err)
	_, err = remote.Head(mover, opts...)
	require.Error(t, err, "output failure must stop before pushing the next image")
	require.ErrorIs(t, PushImages(t.Context(), prefix, authn.Anonymous, true, out), outputErr)
	require.NoError(t, PushImages(t.Context(), prefix, authn.Anonymous, true, io.Discard))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{
		"/v2/" + helper.Context().RepositoryStr() + "/manifests/" + helper.TagStr(),
		"/v2/" + mover.Context().RepositoryStr() + "/manifests/" + mover.TagStr(),
	}, indexPaths)
}

type registryErrorWriter struct{ err error }

func (w registryErrorWriter) Write([]byte) (int, error) { return 0, w.err }

func TestHTTPSOnlyRejectsPlaintextBeforeTransport(t *testing.T) {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, "http://registry.test/v2/image/manifests/tag", nil)
	require.NoError(t, err)
	_, err = (httpsOnly{insecureHost: req.URL.Host, insecure: &http.Transport{}}).RoundTrip(req)
	require.ErrorContains(t, err, "HTTPS")
}

func TestSkipVerifyDoesNotFollowOtherHosts(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	defer srv.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	rt := httpsOnly{insecureHost: "registry.test", insecure: srv.Client().Transport.(*http.Transport)}
	_, err = rt.RoundTrip(req)
	require.ErrorContains(t, err, "x509")
}
