package config_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/config"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func TestRegistryAuth(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DOCKER_CONFIG", dir)
	auth := base64.StdEncoding.EncodeToString([]byte("docker-user:docker-token"))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.json"), []byte(fmt.Sprintf(`{"auths":{"registry.test:5443":{"auth":"%s"}}}`, auth)), 0600))
	for _, tc := range []struct{ name, config, target, username, stdin, wantUser, wantPassword, wantErr string }{
		{name: "anonymous"},
		{name: "explicit null", config: "auth: null"},
		{name: "Docker auths", config: "auth: {dockerConfig: true}", wantUser: "docker-user", wantPassword: "docker-token"},
		{name: "empty auth", config: "auth: {}", wantErr: "dockerConfig"},
		{name: "file rejected", config: "auth: {username: publisher, passwordFile: secret}", wantErr: "unknown field"},
		{name: "inline", config: "auth: {username: publisher, password: ' test-secret '}", wantUser: "publisher", wantPassword: " test-secret "},
		{name: "Docker cross-host", config: "auth: {dockerConfig: true}", target: "other.test", wantErr: "主机或端口"},
		{name: "stdin overrides config", config: "auth: {username: publisher, password: test-secret}", target: "other.test", username: "explicit", stdin: "stdin-token\n", wantUser: "explicit", wantPassword: "stdin-token"},
		{name: "other host", config: "auth: {username: publisher, password: test-secret}", target: "other.test", wantErr: "主机或端口"},
		{name: "other port", config: "auth: {username: publisher, password: test-secret}", target: "registry.test:5000", wantErr: "主机或端口"},
		{name: "empty password", config: "auth: {username: publisher}", wantErr: "password"},
		{name: "no username", config: "auth: {password: secret}", wantErr: "username"},
		{name: "Docker and username", config: "auth: {dockerConfig: true, username: publisher}", wantErr: "不能与"},
		{name: "Docker and password", config: "auth: {dockerConfig: true, password: secret}", wantErr: "不能与"},
		{name: "multiline", config: "auth: {username: publisher, password: \"line-one\\nline-two\"}", wantErr: "单行"},
		{name: "oversized", config: "auth: {username: publisher, password: " + strings.Repeat("x", (64<<10)+1) + "}", wantErr: "64 KiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(dir, "config.yaml")
			require.NoError(t, os.WriteFile(file, []byte("registry:\n  repository: registry.test:5443/km\n  "+tc.config+"\n"), 0600))
			host := tc.target
			if host == "" {
				host = "registry.test:5443"
			}
			dest, err := name.NewRegistry(host)
			require.NoError(t, err)
			cfg, err := config.Read(file)
			if err == nil {
				a, authErr := cfg.Registry.Authenticator(dest, file, tc.username, strings.NewReader(tc.stdin))
				err = authErr
				if err == nil {
					require.Empty(t, tc.wantErr)
					got, err := a.Authorization()
					require.NoError(t, err)
					require.Equal(t, tc.wantUser, got.Username)
					require.Equal(t, tc.wantPassword, got.Password)
					return
				}
			}
			require.NotEmpty(t, tc.wantErr)
			require.ErrorContains(t, err, tc.wantErr)
			require.NotContains(t, err.Error(), "test-secret")
			require.NotContains(t, err.Error(), "line-one")
		})
	}
	target, err := name.NewRegistry("registry.test:5443")
	require.NoError(t, err)
	fallback, err := (config.Registry{}).Authenticator(target, "", "", nil)
	require.NoError(t, err)
	login, err := fallback.Authorization()
	require.NoError(t, err)
	require.Equal(t, "docker-user", login.Username)
	require.Equal(t, "docker-token", login.Password)
}

func TestLoadRegistryAuthResolvesOnlyPlannedHost(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DOCKER_CONFIG", dir)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"auths":{"reg.test:5000":{"auth":"dTpw"},"other.test":{"auth":"eDp5"}}}`), 0600))
	o := nodemigrate.Options{
		RegistryConfig: filepath.Join(dir, "migration.yaml"), RegistryRepository: "reg.test:5000/km",
		HelperPullSecret: "existing", MoverImage: "reg.test:5000/km/kube-migrate-mover:v0.4.0",
	}
	writeConfig := func(repo, auth string) {
		require.NoError(t, os.WriteFile(o.RegistryConfig, []byte("registry:\n  repository: "+repo+"\n  auth: "+auth+"\n"), 0600))
	}
	const dockerConfig = "{dockerConfig: true}"
	for _, repo := range []string{"reg.test:5000/another-project", ""} {
		writeConfig(repo, dockerConfig)
		data, err := config.LoadRegistryAuth(o)
		require.NoError(t, err)
		var docker struct {
			Auths map[string]struct{ Auth string }
		}
		require.NoError(t, json.Unmarshal(data, &docker))
		require.Len(t, docker.Auths, 1)
		require.Equal(t, "dTpw", docker.Auths["reg.test:5000"].Auth)
	}
	state, err := json.Marshal(o)
	require.NoError(t, err)
	require.NotContains(t, string(state), "dTpw")
	writeConfig("other.test/km", dockerConfig)
	data, err := config.LoadRegistryAuth(o)
	require.ErrorContains(t, err, "主机或端口")
	require.Empty(t, data)
	writeConfig("", dockerConfig)
	changed := o
	changed.MoverImage = "other.test/km/kube-migrate-mover:v0.4.0"
	data, err = config.LoadRegistryAuth(changed)
	require.ErrorContains(t, err, "不匹配")
	require.Empty(t, data)

	const inlineAuth = "{username: u, password: test-secret}"
	for _, repo := range []string{"other.test/km", "reg.test:5443/km"} {
		writeConfig(repo, inlineAuth)
		_, err := config.LoadRegistryAuth(o)
		require.ErrorContains(t, err, "主机或端口")
	}
	writeConfig("", inlineAuth)
	_, err = config.LoadRegistryAuth(o)
	require.ErrorContains(t, err, "必须设置 registry.repository")
	writeConfig("reg.test:5000/before-override", inlineAuth)

	data, err = config.LoadRegistryAuth(o)
	require.NoError(t, err)
	require.Contains(t, string(data), "test-secret")
}
