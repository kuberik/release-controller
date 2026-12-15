package controller

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
)

// Metric labels. Per-source series carry all three.
const (
	labelKind      = "kind"
	labelNamespace = "namespace"
	labelName      = "name"
)

// sourceLabels identify a ReleaseSource's series.
var sourceLabels = []string{labelKind, labelNamespace, labelName}

// Metrics (design §4). Per-source series are labelled kind/namespace/name and
// removed when the ReleaseSource is gone.
var (
	syncDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "release_controller_sync_duration_seconds",
		Help:    "Duration of one ReleaseSource sync.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2.5, 10),
	}, []string{labelKind})
	releasesGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "release_controller_releases",
		Help: "Releases in the catalogue of a source.",
	}, sourceLabels)
	slicesGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "release_controller_slices",
		Help: "ReleaseSlices of a source.",
	}, sourceLabels)
	resolveErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "release_controller_resolve_errors_total",
		Help: "Tags whose metadata could not be resolved or was rejected.",
	}, sourceLabels)
)

func init() {
	metrics.Registry.MustRegister(syncDuration, releasesGauge, slicesGauge, resolveErrors)
}

// sourceKind is the kind label value: the Kubernetes kind of the source
// (ReleaseSource, OCIReleaseSource, HTTPReleaseSource). A migrating setup has a
// ReleaseSource and an OCIReleaseSource of the same name; the kind keeps their
// series apart.
func sourceKind(rs kuberikcomv1alpha1.ReleaseSourceObject) string { return rs.SourceKind() }

func observeSync(rs kuberikcomv1alpha1.ReleaseSourceObject, start time.Time) {
	syncDuration.WithLabelValues(sourceKind(rs)).Observe(time.Since(start).Seconds())
}

func forgetMetrics(kind, ns, name string) {
	m := map[string]string{labelKind: kind, labelNamespace: ns, labelName: name}
	releasesGauge.DeletePartialMatch(m)
	slicesGauge.DeletePartialMatch(m)
	resolveErrors.DeletePartialMatch(m)
}
