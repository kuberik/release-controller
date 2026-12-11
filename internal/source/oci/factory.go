package oci

import (
	"context"
	"errors"
	"fmt"

	imagev1 "github.com/fluxcd/image-reflector-controller/api/v1"
	"github.com/google/go-containerregistry/pkg/authn"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

// Kind is the registration key of this source.
const Kind = "oci"

func init() {
	source.Register(Kind, Factory)
	source.RegisterObject(v1alpha1.KindOCIReleaseSource, ObjectFactory)
}

// AddToScheme registers the Flux image.toolkit.fluxcd.io types the factory
// reads (ImagePolicy, ImageRepository). Call it on the manager's scheme.
func AddToScheme(s *runtime.Scheme) error { return imagev1.AddToScheme(s) }

// Factory builds the OCI source for a ReleaseSource. It reads only the spec of
// the referenced ImagePolicy and ImageRepository (never status) and the
// secretRef Secret, all in the ReleaseSource's namespace.
func Factory(ctx context.Context, c client.Reader, rs *v1alpha1.ReleaseSource) (source.Source, error) {
	cfg, err := ResolveConfig(ctx, c, rs)
	if err != nil {
		return nil, err
	}
	return New(cfg)
}

// ObjectFactory builds the OCI source for an OCIReleaseSource (or the
// deprecated ReleaseSource): the spec is the same, lifted one level.
func ObjectFactory(ctx context.Context, c client.Reader, obj v1alpha1.ReleaseSourceObject) (source.Source, error) {
	var spec *v1alpha1.OCISource
	switch o := obj.(type) {
	case *v1alpha1.OCIReleaseSource:
		spec = o.Spec.OCISource()
	case *v1alpha1.ReleaseSource:
		spec = o.Spec.OCI
	}
	cfg, err := resolveSpec(ctx, c, obj.GetNamespace(), obj.GetName(), spec)
	if err != nil {
		return nil, err
	}
	return New(cfg)
}

// ResolveConfig turns spec.oci into a Config, following imagePolicyRef.
func ResolveConfig(ctx context.Context, c client.Reader, rs *v1alpha1.ReleaseSource) (Config, error) {
	return resolveSpec(ctx, c, rs.Namespace, rs.Name, rs.Spec.OCI)
}

func resolveSpec(ctx context.Context, c client.Reader, ns, name string, spec *v1alpha1.OCISource) (Config, error) {
	if spec == nil {
		return Config{}, errors.New("oci: spec.oci is not set")
	}
	var cfg Config
	var secretName, provider, serviceAccountName string

	if spec.ImagePolicyRef != nil {
		var pol imagev1.ImagePolicy
		if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: spec.ImagePolicyRef.Name}, &pol); err != nil {
			return Config{}, fmt.Errorf("failed to get ImagePolicy: %w", err)
		}
		ref := pol.Spec.ImageRepositoryRef
		if ref.Namespace != "" && ref.Namespace != ns {
			return Config{}, fmt.Errorf("ImagePolicy %s references ImageRepository in namespace %s; cross-namespace refs are not supported", pol.Name, ref.Namespace)
		}
		var repo imagev1.ImageRepository
		if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: ref.Name}, &repo); err != nil {
			return Config{}, fmt.Errorf("failed to get ImageRepository: %w", err)
		}
		cfg.Image = repo.Spec.Image
		cfg.Insecure = repo.Spec.Insecure
		cfg.Exclude = repo.Spec.ExclusionList
		if repo.Spec.SecretRef != nil {
			secretName = repo.Spec.SecretRef.Name
		}
		provider, serviceAccountName = repo.Spec.Provider, repo.Spec.ServiceAccountName
		if pol.Spec.FilterTags != nil {
			cfg.FilterTags = &v1alpha1.TagFilter{Pattern: pol.Spec.FilterTags.Pattern, Extract: pol.Spec.FilterTags.Extract}
		}
		cfg.Policy = convertPolicy(pol.Spec.Policy)
	} else {
		cfg.Image = spec.Image
		cfg.Insecure = spec.Insecure
		cfg.FilterTags = spec.FilterTags
		cfg.Policy = spec.Policy
		if spec.SecretRef != nil {
			secretName = spec.SecretRef.Name
		}
		provider, serviceAccountName = spec.Provider, spec.ServiceAccountName
	}

	// As in Flux image-reflector-controller: a cloud provider logs in through
	// the cloud only (secretRef and imagePullSecrets are not read); otherwise
	// secretRef, then the ServiceAccount's imagePullSecrets.
	var secrets []corev1.Secret
	if secretName != "" && !isCloudProvider(provider) {
		var secret corev1.Secret
		if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: secretName}, &secret); err != nil {
			return Config{}, fmt.Errorf("failed to get secret: %w", err)
		}
		secrets = append(secrets, secret)
	}
	if serviceAccountName != "" && !isCloudProvider(provider) {
		pulls, err := imagePullSecrets(ctx, c, ns, serviceAccountName)
		if err != nil {
			return Config{}, err
		}
		secrets = append(secrets, pulls...)
	}
	var kc authn.Keychain
	var err error
	if isCloudProvider(provider) {
		kc, err = newCloudKeychain(ctx, provider, cfg.Image, cfg.Insecure, ns, name, serviceAccountName)
	} else {
		kc, err = keychainFromSecrets(secrets)
	}
	if err != nil {
		return Config{}, err
	}
	cfg.Keychain = kc
	return cfg, nil
}

// imagePullSecrets reads the imagePullSecrets of a ServiceAccount.
func imagePullSecrets(ctx context.Context, c client.Reader, ns, name string) ([]corev1.Secret, error) {
	var sa corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &sa); err != nil {
		return nil, fmt.Errorf("failed to get ServiceAccount: %w", err)
	}
	var out []corev1.Secret
	for _, ref := range sa.ImagePullSecrets {
		var secret corev1.Secret
		if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: ref.Name}, &secret); err != nil {
			return nil, fmt.Errorf("failed to get imagePullSecret %s of ServiceAccount %s: %w", ref.Name, name, err)
		}
		out = append(out, secret)
	}
	return out, nil
}

func convertPolicy(p imagev1.ImagePolicyChoice) *v1alpha1.OrderPolicy {
	switch {
	case p.SemVer != nil:
		return &v1alpha1.OrderPolicy{SemVer: &v1alpha1.SemVerPolicy{Range: p.SemVer.Range}}
	case p.Alphabetical != nil:
		return &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{Order: p.Alphabetical.Order}}
	case p.Numerical != nil:
		return &v1alpha1.OrderPolicy{Numerical: &v1alpha1.NumericalPolicy{Order: p.Numerical.Order}}
	}
	return nil
}
