package config

import (
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

// Authenticator selects a single registry login. With a configuration file,
// omitting auth means anonymous access, even on a logged-in workstation.
func (reg Registry) Authenticator(target name.Registry, configPath, username string, input io.Reader) (authn.Authenticator, error) {
	if username != "" {
		return passwordAuth(username, input)
	}
	if reg.Auth == nil {
		if configPath == "" {
			return authn.DefaultKeychain.Resolve(target)
		}
		return authn.Anonymous, nil
	}
	if err := reg.checkRegistryHost(target); err != nil {
		return nil, err
	}
	return reg.Auth.resolve(target)
}

func (reg Registry) checkRegistryHost(target name.Registry) error {
	if reg.Repository == "" {
		if reg.Auth.DockerConfig {
			return nil
		}
		return errors.New("使用 registry.auth.username 和 password 时必须设置 registry.repository，以绑定仓库主机和端口")
	}
	original, err := toolassets.RegistryTag(reg.Repository, toolassets.DefaultHelperImage)
	if err != nil {
		return err
	}
	if original.RegistryStr() != target.RegistryStr() {
		return errors.New("目标仓库与配置中的 registry.repository 主机或端口不同，拒绝复用 registry.auth")
	}
	return nil
}

func (a RegistryAuth) resolve(target name.Registry) (authn.Authenticator, error) {
	if a.DockerConfig {
		return authn.DefaultKeychain.Resolve(target)
	}
	return &authn.Basic{Username: a.Username, Password: a.Password}, nil
}

func validPassword(password string) bool {
	return password != "" && len(password) <= 65536 && !strings.ContainsAny(password, "\r\n")
}

func passwordAuth(username string, input io.Reader) (authn.Authenticator, error) {
	b, err := io.ReadAll(io.LimitReader(input, 65537))
	if err != nil {
		return nil, err
	}
	password := strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
	if len(b) > 65536 || !validPassword(password) {
		return nil, errors.New("仓库密码须为非空单行，长度不超过 64 KiB")
	}
	return &authn.Basic{Username: username, Password: password}, nil
}

// CheckTargets validates the YAML login against the effective repository and
// the tool images that would use its credentials, without loading the login.
func (reg Registry) CheckTargets(o nodemigrate.Options) (name.Registry, error) {
	if o.RegistryRepository == "" {
		return name.Registry{}, errors.New("registry.auth 需要 registry.repository 或 --registry 指定目标仓库")
	}
	helper, err := toolassets.RegistryTag(o.RegistryRepository, toolassets.DefaultHelperImage)
	if err != nil {
		return name.Registry{}, err
	}
	if err := reg.checkRegistryHost(helper.Registry); err != nil {
		return name.Registry{}, err
	}
	mover, err := toolassets.RegistryTag(o.RegistryRepository, toolassets.DefaultMoverImage)
	if err != nil {
		return name.Registry{}, err
	}
	for _, image := range []struct{ source, actual, secret string }{
		{helper.String(), o.HelperImage, o.HelperPullSecret},
		{mover.String(), o.MoverImage, o.MoverPullSecret},
	} {
		if image.secret == "" && image.source != image.actual {
			return name.Registry{}, errors.New("迁移镜像与生效的 registry.repository 不匹配，拒绝下发仓库凭据")
		}
	}
	return helper.Registry, nil
}

// LoadRegistryAuth runs only at apply/resume. Keep credentials out of the checkpoint,
// and never copy unrelated logins or host-specific credential helpers into Kubernetes.
func LoadRegistryAuth(o nodemigrate.Options) ([]byte, error) {
	cfg, err := Read(o.RegistryConfig)
	if err != nil {
		return nil, err
	}
	reg := cfg.Registry
	if reg.Auth == nil {
		return nil, errors.New("计划使用的 registry.auth 已被移除")
	}
	target, err := reg.CheckTargets(o)
	if err != nil {
		return nil, err
	}
	auth, err := reg.Auth.resolve(target)
	if err != nil {
		return nil, err
	}
	login, err := auth.Authorization()
	if err != nil {
		return nil, err
	}
	if login == nil || login.Username == "" || login.Password == "" {
		return nil, errors.New("未找到可用于拉取镜像的仓库账号密码，匿名仓库请省略 registry.auth")
	}
	return json.Marshal(map[string]map[string]authn.AuthConfig{"auths": {
		target.RegistryStr(): {Username: login.Username, Password: login.Password},
	}})
}
