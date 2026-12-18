package oci

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	imagev1 "github.com/fluxcd/image-reflector-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kuberik/release-controller/api/v1alpha1"
)

func authScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1alpha1.AddToScheme(s)
	_ = AddToScheme(s)
	return s
}

func ociSource(spec v1alpha1.OCISource) *v1alpha1.ReleaseSource {
	return &v1alpha1.ReleaseSource{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "rs"},
		Spec: v1alpha1.ReleaseSourceSpec{OCI: &spec}}
}

// The generic provider with serviceAccountName logs in with the
// ServiceAccount's imagePullSecrets, as a Flux OCIRepository does.
func TestServiceAccountImagePullSecrets(t *testing.T) {
	r := newReg(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if u, p, ok := req.BasicAuth(); !ok || u != "u" || p != "p" {
				w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			h.ServeHTTP(w, req)
		})
	})
	r.put("v1", mtManifest, image(nil, nil, nil))

	other := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "other"},
		Data: map[string][]byte{".dockerconfigjson": []byte(`{"auths":{"example.com":{"username":"x","password":"y"}}}`)}}
	creds := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "creds"},
		Data: map[string][]byte{".dockerconfigjson": []byte(fmt.Sprintf(`{"auths":{%q:{"username":"u","password":"p"}}}`, r.host))}}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "puller"},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "other"}, {Name: "creds"}}}
	c := fake.NewClientBuilder().WithScheme(authScheme()).WithObjects(other, creds, sa).Build()

	rs := ociSource(v1alpha1.OCISource{Image: r.host + "/app", Insecure: true, ServiceAccountName: "puller",
		Policy: &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}})
	src, err := Factory(context.Background(), c, rs)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := src.Discover(context.Background(), ""); err != nil || len(res.Refs) != 1 {
		t.Fatalf("discover with the ServiceAccount's second pull secret: %v %v", res, err)
	}

	rs.Spec.OCI.ServiceAccountName = "missing"
	if _, err := Factory(context.Background(), c, rs); err == nil || !strings.Contains(err.Error(), "ServiceAccount") {
		t.Fatalf("a missing ServiceAccount is a config error, got %v", err)
	}
}

func resolveKeychain(t *testing.T, c client.Reader, rs *v1alpha1.ReleaseSource) authn.Keychain {
	t.Helper()
	cfg, err := ResolveConfig(context.Background(), c, rs)
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Keychain
}

func TestCloudProviderKeychain(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(authScheme()).Build()
	const ecr = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/app"

	// aws without serviceAccountName: the controller's own identity; nothing
	// is fetched until the registry is called.
	kc, ok := resolveKeychain(t, c, ociSource(v1alpha1.OCISource{Image: ecr, Provider: "aws"})).(*cloudKeychain)
	if !ok || kc.registry != "123456789012.dkr.ecr.eu-west-1.amazonaws.com" {
		t.Fatalf("aws provider must give a cloud keychain for the ECR registry, got %#v", kc)
	}
	other, _ := name.NewRepository("ghcr.io/org/app")
	if a, err := kc.Resolve(other); err != nil || a != authn.Anonymous {
		t.Fatalf("other registries stay anonymous: %v %v", a, err)
	}

	// A login failure surfaces when the registry is called (source
	// unreachable), not as a config error.
	bad, ok := resolveKeychain(t, c, ociSource(v1alpha1.OCISource{Image: "ghcr.io/org/app", Provider: "aws"})).(*cloudKeychain)
	if !ok {
		t.Fatal("cloud keychain expected")
	}
	if _, err := bad.Resolve(other); err == nil || !strings.Contains(err.Error(), "aws") {
		t.Fatalf("aws login for a non-ECR image must fail on use, got %v", err)
	}

	// serviceAccountName with a cloud provider needs workload identity.
	saved := workloadIdentity
	t.Cleanup(func() { workloadIdentity = saved })
	workloadIdentity.client = nil
	if _, err := ResolveConfig(context.Background(), c, ociSource(v1alpha1.OCISource{Image: ecr, Provider: "aws", ServiceAccountName: "app"})); err == nil {
		t.Fatal("serviceAccountName without workload identity must be a config error")
	}
	EnableWorkloadIdentity(fake.NewClientBuilder().WithScheme(authScheme()).Build(), nil)
	if _, ok := resolveKeychain(t, c, ociSource(v1alpha1.OCISource{Image: ecr, Provider: "aws", ServiceAccountName: "app"})).(*cloudKeychain); !ok {
		t.Fatal("aws + serviceAccountName must give a cloud keychain")
	}

	// A cloud provider logs in through the cloud only, as in Flux
	// image-reflector-controller: a leftover secretRef on the ImageRepository
	// is not read (the CRD forbids secretRef with a cloud provider on a
	// ReleaseSource; an ImageRepository may still say both).
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "creds"},
		Data: map[string][]byte{".dockerconfigjson": []byte(`{"auths":{"x":{"username":"u","password":"p"}}}`)}}
	repo := &imagev1.ImageRepository{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "repo"},
		Spec: imagev1.ImageRepositorySpec{Image: ecr, Provider: "aws", SecretRef: &meta.LocalObjectReference{Name: "creds"}}}
	pol := &imagev1.ImagePolicy{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pol"},
		Spec: imagev1.ImagePolicySpec{ImageRepositoryRef: meta.NamespacedObjectReference{Name: "repo"},
			Policy: imagev1.ImagePolicyChoice{Alphabetical: &imagev1.AlphabeticalPolicy{}}}}
	c2 := fake.NewClientBuilder().WithScheme(authScheme()).WithObjects(secret, repo, pol).Build()
	byPolicy := ociSource(v1alpha1.OCISource{ImagePolicyRef: &corev1.LocalObjectReference{Name: "pol"}})
	if _, ok := resolveKeychain(t, c2, byPolicy).(*cloudKeychain); !ok {
		t.Fatal("ImageRepository provider wins over its secretRef")
	}
	if err := c2.Delete(context.Background(), secret); err != nil {
		t.Fatal(err)
	}
	if _, ok := resolveKeychain(t, c2, byPolicy).(*cloudKeychain); !ok {
		t.Fatal("a missing leftover secret is not read with a cloud provider")
	}

	// The ImageRepository's provider and serviceAccountName are followed.
	repo.Spec.SecretRef = nil
	repo.Spec.ServiceAccountName = "app"
	if err := c2.Update(context.Background(), repo); err != nil {
		t.Fatal(err)
	}
	if _, ok := resolveKeychain(t, c2, byPolicy).(*cloudKeychain); !ok {
		t.Fatal("ImageRepository provider aws must give a cloud keychain")
	}
}

// An OCIReleaseSource carries provider and serviceAccountName to the source.
func TestOCIReleaseSourceCloudProvider(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(authScheme()).Build()
	obj := &v1alpha1.OCIReleaseSource{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "api"},
		Spec: v1alpha1.OCIReleaseSourceSpec{Image: "123456789012.dkr.ecr.eu-west-1.amazonaws.com/app", Provider: "aws",
			Policy: &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}}}
	cfg, err := resolveSpec(context.Background(), c, obj.Namespace, obj.Name, obj.Spec.OCISource())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cfg.Keychain.(*cloudKeychain); !ok {
		t.Fatalf("OCIReleaseSource provider aws must give a cloud keychain, got %T", cfg.Keychain)
	}
}
