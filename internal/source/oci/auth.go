package oci

import (
	"context"
	"fmt"
	"sync"

	"github.com/fluxcd/pkg/auth"
	authutils "github.com/fluxcd/pkg/auth/utils"
	"github.com/fluxcd/pkg/cache"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// GenericProvider is the default provider: static credentials only.
const GenericProvider = "generic"

// workloadIdentity is what cloud providers need to log in as a ServiceAccount.
// It is set once at start by EnableWorkloadIdentity.
var workloadIdentity struct {
	client client.Client
	cache  *cache.TokenCache
}

// EnableWorkloadIdentity lets spec.oci.serviceAccountName with a cloud provider
// log in as that ServiceAccount: c requests its tokens (it needs get on
// serviceaccounts and create on serviceaccounts/token) and tokens, when not
// nil, keeps the registry credentials until they expire, so a sync every minute
// does not call the cloud's token service every minute.
func EnableWorkloadIdentity(c client.Client, tokens *cache.TokenCache) {
	auth.EnableObjectLevelWorkloadIdentity()
	workloadIdentity.client = c
	workloadIdentity.cache = tokens
}

// cloudKeychain logs in to the image's registry with Flux's provider
// credentials (aws, azure, gcp). The credentials are fetched on first use, so a
// failed login fails the registry call (the source is unreachable), not the
// configuration.
type cloudKeychain struct {
	registry string
	fetch    func() (authn.Authenticator, error)

	once sync.Once
	auth authn.Authenticator
	err  error
}

func (k *cloudKeychain) Resolve(resource authn.Resource) (authn.Authenticator, error) {
	if resource.RegistryStr() != k.registry {
		return authn.Anonymous, nil
	}
	k.once.Do(func() { k.auth, k.err = k.fetch() })
	return k.auth, k.err
}

// newCloudKeychain returns the keychain of a cloud provider for image, as the
// ServiceAccount serviceAccountName in namespace when it is set, else as the
// controller's own identity.
func newCloudKeychain(ctx context.Context, provider, image string, insecure bool,
	namespace, sourceName, serviceAccountName string) (authn.Keychain, error) {
	var opts []name.Option
	if insecure {
		opts = append(opts, name.Insecure)
	}
	repo, err := name.NewRepository(image, opts...)
	if err != nil {
		return nil, fmt.Errorf("invalid image %q: %w", image, err)
	}
	var authOpts []auth.Option
	if serviceAccountName != "" && workloadIdentity.client == nil {
		return nil, fmt.Errorf("serviceAccountName with provider %s needs workload identity, which this controller was started without", provider)
	}
	if workloadIdentity.client != nil {
		// The namespace is passed even without serviceAccountName so that a
		// --default-service-account lockdown applies, as in Flux.
		authOpts = append(authOpts,
			auth.WithClient(workloadIdentity.client),
			auth.WithServiceAccountNamespace(namespace))
		if serviceAccountName != "" {
			authOpts = append(authOpts, auth.WithServiceAccountName(serviceAccountName))
		}
	}
	if workloadIdentity.cache != nil {
		authOpts = append(authOpts, auth.WithCache(*workloadIdentity.cache, cache.InvolvedObject{
			Kind: "ReleaseSource", Name: sourceName, Namespace: namespace, Operation: "reconcile",
		}))
	}
	return &cloudKeychain{
		registry: repo.RegistryStr(),
		fetch: func() (authn.Authenticator, error) {
			a, err := authutils.GetArtifactRegistryCredentials(ctx, provider, image, authOpts...)
			if err != nil {
				return nil, fmt.Errorf("failed to get credentials from %s: %w", provider, err)
			}
			return a, nil
		},
	}, nil
}

// isCloudProvider reports whether provider logs in through a cloud identity.
func isCloudProvider(provider string) bool {
	return provider != "" && provider != GenericProvider
}
