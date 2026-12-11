package oci

import (
	"bytes"
	"fmt"

	"github.com/docker/cli/cli/config"
	"github.com/docker/cli/cli/config/configfile"
	"github.com/google/go-containerregistry/pkg/authn"
	corev1 "k8s.io/api/core/v1"
)

// dockerConfigKeychain implements authn.Keychain over a Docker config JSON.
// Moved verbatim from rollout-controller.
type dockerConfigKeychain struct {
	config *configfile.ConfigFile
}

func (k *dockerConfigKeychain) Resolve(resource authn.Resource) (authn.Authenticator, error) {
	for registry, auth := range k.config.AuthConfigs {
		if resource.RegistryStr() == registry {
			return authn.FromConfig(authn.AuthConfig{
				Username: auth.Username,
				Password: auth.Password,
			}), nil
		}
	}
	return authn.Anonymous, nil
}

// keychainFromSecret mirrors getImageRepositoryAuthentication: .dockerconfigjson
// from the secret if present, else authn.DefaultKeychain.
func keychainFromSecret(secret *corev1.Secret) (authn.Keychain, error) {
	if secret != nil {
		return keychainFromSecrets([]corev1.Secret{*secret})
	}
	return authn.DefaultKeychain, nil
}

// keychainFromSecrets reads the .dockerconfigjson of each secret; the first
// secret with credentials for a registry wins. Secrets without the key are
// skipped; with none left it is authn.DefaultKeychain.
func keychainFromSecrets(secrets []corev1.Secret) (authn.Keychain, error) {
	var kcs []authn.Keychain
	for i := range secrets {
		raw, ok := secrets[i].Data[".dockerconfigjson"]
		if !ok {
			continue
		}
		configFile, err := config.LoadFromReader(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("failed to load Docker config from secret %s: %w", secrets[i].Name, err)
		}
		kcs = append(kcs, &dockerConfigKeychain{config: configFile})
	}
	switch len(kcs) {
	case 0:
		return authn.DefaultKeychain, nil
	case 1:
		return kcs[0], nil
	}
	return authn.NewMultiKeychain(kcs...), nil
}
