package controller

import (
	"context"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
)

// +kubebuilder:rbac:groups=kuberik.com,resources=rollouts,verbs=get;list;watch

// Rollouts are read as unstructured objects: release-controller takes no Go
// dependency on rollout-controller. Only three fields matter,
// spec.releaseSourceRef.{kind,name} and status.history[0].version.tag and history[1].
var rolloutGVK = schema.GroupVersionKind{Group: "kuberik.com", Version: "v1alpha1", Kind: "Rollout"}

func newRolloutObject() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(rolloutGVK)
	return u
}

// rolloutSource is the source a Rollout reads: a missing kind means
// OCIReleaseSource.
func rolloutSource(u *unstructured.Unstructured) (kind, name string, ok bool) {
	name, _, _ = unstructured.NestedString(u.Object, "spec", "releaseSourceRef", "name")
	if name == "" {
		return "", "", false
	}
	kind, _, _ = unstructured.NestedString(u.Object, "spec", "releaseSourceRef", "kind")
	if kind == "" {
		kind = kuberikcomv1alpha1.KindOCIReleaseSource
	}
	return kind, name, true
}

// rolloutRunningTags are the tags a Rollout stands on: status.history[0] (what
// runs) and status.history[1] (the rollback target). Both are admitted by a
// rebuild and protected from retention.
func rolloutRunningTags(u *unstructured.Unstructured) []string {
	hist, _, _ := unstructured.NestedSlice(u.Object, "status", "history")
	var out []string
	for i := 0; i < len(hist) && i < 2; i++ {
		h, _ := hist[i].(map[string]any)
		if tag, _, _ := unstructured.NestedString(h, "version", "tag"); tag != "" {
			out = append(out, tag)
		}
	}
	return out
}

// deployedTags are the tags that Rollouts in the source's namespace, naming
// this source, run or can roll back to. The deprecated ReleaseSource is not
// covered. A cluster without the Rollout CRD, a manager that has not seen it
// yet, and a controller that may not list Rollouts all give none: the sources
// keep syncing, without that protection (a Warning Event says so once).
func (r *ReleaseSourceReconciler) deployedTags(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject, mem *sourceMem) (map[string]bool, error) {
	if rs.SourceKind() == kuberikcomv1alpha1.KindReleaseSource {
		return nil, nil
	}
	if r.rolloutsGated && !r.rolloutsServed.Load() {
		return nil, nil
	}
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(rolloutGVK.GroupVersion().WithKind("RolloutList"))
	if err := r.Client.List(ctx, list, client.InNamespace(rs.GetNamespace())); err != nil {
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return nil, nil
		}
		if apierrors.IsForbidden(err) {
			if !mem.rolloutsWarned {
				mem.rolloutsWarned = true
				r.event(rs, "Warning", "RolloutsUnreadable", "the controller may not list Rollouts (RBAC get/list/watch on rollouts.kuberik.com): tags that Rollouts run are not protected from retention or admitted by a rebuild")
			}
			return nil, nil
		}
		return nil, err
	}
	mem.rolloutsWarned = false
	out := map[string]bool{}
	for i := range list.Items {
		kind, name, ok := rolloutSource(&list.Items[i])
		if !ok || kind != rs.SourceKind() || name != rs.GetName() {
			continue
		}
		for _, tag := range rolloutRunningTags(&list.Items[i]) {
			out[tag] = true
		}
	}
	return out, nil
}

// missingKey identifies a set of required tags the catalogue lacks.
func missingKey(required, have map[string]bool) string {
	var m []string
	for t := range required {
		if !have[t] {
			m = append(m, t)
		}
	}
	sort.Strings(m)
	return strings.Join(m, "\x00")
}

// rolloutProbeInterval is how often a controller that could not read Rollouts
// tries again (the Rollout CRD may be installed later, or RBAC fixed).
var rolloutProbeInterval = 30 * time.Second

// watchRolloutsWhenReadable adds the Rollout watch to c once listing Rollouts
// works, polling until then, the way rollout-controller picks up a CRD that
// appears after it started. Reads of Rollouts stay off until then, so a missing
// CRD or a Forbidden never blocks on an informer that cannot sync.
func (r *ReleaseSourceReconciler) watchRolloutsWhenReadable(ctx context.Context, mgr ctrl.Manager, c controller.Controller, sourceKind string) error {
	log := logf.Log.WithName("rollouts-" + sourceKind)
	t := time.NewTicker(rolloutProbeInterval)
	defer t.Stop()
	lastErr := ""
	for {
		probe := &unstructured.UnstructuredList{}
		probe.SetGroupVersionKind(rolloutGVK.GroupVersion().WithKind("RolloutList"))
		err := mgr.GetAPIReader().List(ctx, probe, client.Limit(1))
		if err == nil {
			err = c.Watch(source.Kind[client.Object](mgr.GetCache(), newRolloutObject(), handler.EnqueueRequestsFromMapFunc(rolloutRequests(sourceKind)), rolloutPredicate()))
			if err == nil {
				r.rolloutsServed.Store(true)
				log.Info("Rollouts are readable; watching them")
				return nil
			}
		}
		if msg := err.Error(); msg != lastErr {
			lastErr = msg
			log.Info("Rollouts are not readable yet; tags that Rollouts run are not protected", "reason", msg)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// rolloutRequests maps a Rollout to the source of the given kind it names.
func rolloutRequests(sourceKind string) handler.MapFunc {
	return func(_ context.Context, obj client.Object) []reconcile.Request {
		u, ok := obj.(*unstructured.Unstructured)
		if !ok {
			return nil
		}
		kind, name, ok := rolloutSource(u)
		if !ok || kind != sourceKind {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: u.GetNamespace(), Name: name}}}
	}
}

// rolloutPredicate lets through a new Rollout and a change of the source it
// names or the tag it runs, and nothing else: a Rollout's status changes all
// the time and each one must not cost a listing.
func rolloutPredicate() predicate.Predicate {
	key := func(o client.Object) [3]string {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			return [3]string{}
		}
		kind, name, _ := rolloutSource(u)
		return [3]string{kind, name, strings.Join(rolloutRunningTags(u), "\x00")}
	}
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		UpdateFunc:  func(e event.UpdateEvent) bool { return key(e.ObjectOld) != key(e.ObjectNew) },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}
