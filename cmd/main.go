/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"crypto/tls"
	"flag"
	"os"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"github.com/fluxcd/pkg/auth"
	"github.com/fluxcd/pkg/cache"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/controller"
	"github.com/kuberik/release-controller/internal/source/http"
	"github.com/kuberik/release-controller/internal/source/oci"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(kuberikcomv1alpha1.AddToScheme(scheme))
	utilruntime.Must(oci.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var maxReleasesPerSlice, maxResolvesPerSync, concurrent int
	var maxSliceBytes int64
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	opts := zap.Options{
		Development: true,
	}
	flag.IntVar(&maxReleasesPerSlice, "max-releases-per-slice", 100,
		"Releases per ReleaseSlice before it is sealed (1-1000).")
	flag.Int64Var(&maxSliceBytes, "max-slice-bytes", 262144,
		"Encoded size at which a ReleaseSlice is sealed early.")
	flag.IntVar(&maxResolvesPerSync, "max-resolves-per-sync", 50,
		"Maximum tag metadata resolutions per sync of one ReleaseSource.")
	flag.IntVar(&concurrent, "concurrent", 4,
		"Maximum concurrent reconciles of each source kind (every kind has its own workers).")
	var httpMaxBytes int64
	var httpCostLimit uint64
	var httpMaxFetches int
	var httpAllowedCIDRs string
	flag.Int64Var(&httpMaxBytes, "http-max-response-bytes", 4<<20,
		"HTTPReleaseSource: largest response body read, after decompression.")
	flag.Uint64Var(&httpCostLimit, "http-cel-cost-limit", 1_000_000,
		"HTTPReleaseSource: CEL cost limit of one evaluation of the releases expression.")
	flag.IntVar(&httpMaxFetches, "http-max-concurrent-fetches", 2,
		"HTTPReleaseSource: fetches in flight at once (bounds memory).")
	flag.StringVar(&httpAllowedCIDRs, "http-allowed-cidrs", "",
		"HTTPReleaseSource: comma-separated CIDRs of internal ranges feeds may live in. "+
			"Private ranges are refused otherwise; loopback, link-local and cloud metadata addresses are never allowed.")
	var tokenCacheSize int
	var defaultServiceAccount string
	flag.StringVar(&defaultServiceAccount, "default-service-account", "",
		"Multi-tenant lockdown, as in Flux: a ReleaseSource with a cloud provider and no serviceAccountName logs in as "+
			"this ServiceAccount of its own namespace instead of as the controller.")
	flag.IntVar(&tokenCacheSize, "token-cache-max-size", 100,
		"Registry tokens of cloud providers (provider on an OCIReleaseSource) kept until they expire. 0 disables the cache.")
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	if maxReleasesPerSlice < 1 || maxReleasesPerSlice > 1000 {
		setupLog.Error(nil, "--max-releases-per-slice must be between 1 and 1000", "value", maxReleasesPerSlice)
		os.Exit(1)
	}
	if httpMaxBytes < 1 || httpCostLimit < 1 || httpMaxFetches < 1 {
		setupLog.Error(nil,
			"--http-max-response-bytes, --http-cel-cost-limit and --http-max-concurrent-fetches must be positive")
		os.Exit(1)
	}
	allowedCIDRs, err := http.ParseCIDRs(httpAllowedCIDRs)
	if err != nil {
		setupLog.Error(err, "invalid --http-allowed-cidrs")
		os.Exit(1)
	}
	http.Configure(http.Limits{
		MaxResponseBytes: httpMaxBytes, CELCostLimit: httpCostLimit,
		MaxConcurrentFetches: httpMaxFetches, AllowedCIDRs: allowedCIDRs,
	})
	if maxSliceBytes < 1 || maxResolvesPerSync < 1 || concurrent < 1 {
		setupLog.Error(nil, "--max-slice-bytes, --max-resolves-per-sync and --concurrent must be positive")
		os.Exit(1)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("disabling http/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.22.4/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.22.4/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		// Rollouts are read as unstructured objects: serve them from the cache
		// the Rollout watch fills, not live from the API server.
		Client:                 client.Options{Cache: &client.CacheOptions{Unstructured: true}},
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		// Own lease: rollout-controller holds 8108ddc4.kuberik.com in the same namespace.
		LeaderElectionID: "release-controller.kuberik.com",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// Cloud registry logins as a ReleaseSource's serviceAccountName request
	// tokens for it; an uncached client so no ServiceAccount informer starts.
	authClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: mgr.GetScheme()})
	if err != nil {
		setupLog.Error(err, "unable to create workload identity client")
		os.Exit(1)
	}
	var tokens *cache.TokenCache
	if tokenCacheSize > 0 {
		if tokens, err = cache.NewTokenCache(tokenCacheSize); err != nil {
			setupLog.Error(err, "unable to create token cache")
			os.Exit(1)
		}
	}
	oci.EnableWorkloadIdentity(authClient, tokens)
	if defaultServiceAccount != "" {
		auth.SetDefaultServiceAccount(defaultServiceAccount)
	}

	core := &controller.ReleaseSourceReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),

		MaxReleasesPerSlice:     maxReleasesPerSlice,
		MaxSliceBytes:           maxSliceBytes,
		MaxResolvesPerSync:      maxResolvesPerSync,
		MaxConcurrentReconciles: concurrent,
	}
	// The deprecated ReleaseSource is reconciled for one more release.
	if err := core.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "ReleaseSource")
		os.Exit(1)
	}
	if err := (&controller.OCIReleaseSourceReconciler{Core: core}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "OCIReleaseSource")
		os.Exit(1)
	}
	if err := (&controller.HTTPReleaseSourceReconciler{Core: core}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "HTTPReleaseSource")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
