package http

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

func init() { source.RegisterObject(v1alpha1.KindHTTPReleaseSource, Factory) }

// Factory builds the HTTP source of an HTTPReleaseSource. It reads the
// secretRef and certSecretRef Secrets of the object's namespace.
func Factory(ctx context.Context, c client.Reader, obj v1alpha1.ReleaseSourceObject) (source.Source, error) {
	h, ok := obj.(*v1alpha1.HTTPReleaseSource)
	if !ok {
		return nil, fmt.Errorf("http: %T is not an HTTPReleaseSource", obj)
	}
	cfg := Config{
		URL: h.Spec.URL, Insecure: h.Spec.Insecure, Expression: h.Spec.Releases, Policy: h.Spec.Policy,
		Timeout: defaultFetchTimeout,
	}
	if h.Spec.Timeout != nil {
		cfg.Timeout = h.Spec.Timeout.Duration
	}
	if cfg.Timeout <= 0 || cfg.Timeout > 5*time.Minute {
		return nil, fmt.Errorf("http: timeout must be above 0s and at most 5m")
	}
	if ref := h.Spec.SecretRef; ref != nil {
		var sec corev1.Secret
		if err := c.Get(ctx, client.ObjectKey{Namespace: h.Namespace, Name: ref.Name}, &sec); err != nil {
			return nil, fmt.Errorf("failed to get secret: %w", err)
		}
		cfg.Auth = Auth{Username: string(sec.Data["username"]), Password: string(sec.Data["password"]), BearerToken: string(sec.Data["bearerToken"])}
		if cfg.Auth.BearerToken == "" && cfg.Auth.Username == "" && cfg.Auth.Password == "" {
			return nil, fmt.Errorf("secret %s has none of username+password or bearerToken", ref.Name)
		}
	}
	if ref := h.Spec.CertSecretRef; ref != nil {
		var sec corev1.Secret
		if err := c.Get(ctx, client.ObjectKey{Namespace: h.Namespace, Name: ref.Name}, &sec); err != nil {
			return nil, fmt.Errorf("failed to get secret: %w", err)
		}
		cfg.TLS = TLS{CA: sec.Data["ca.crt"], Cert: sec.Data["tls.crt"], Key: sec.Data["tls.key"]}
	}
	return New(cfg)
}
