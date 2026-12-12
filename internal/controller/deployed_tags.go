package controller

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
)

// +kubebuilder:rbac:groups=kuberik.com,resources=rollouts,verbs=get;list;watch

// Rollouts are read as unstructured objects: release-controller takes no Go
// dependency on rollout-controller. Only three fields matter,
// spec.releaseSourceRef.{kind,name} and status.history[0].version.tag.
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

// rolloutDeployedTag is the tag the Rollout runs: status.history[0].version.tag.
func rolloutDeployedTag(u *unstructured.Unstructured) string {
	hist, _, _ := unstructured.NestedSlice(u.Object, "status", "history")
	if len(hist) == 0 {
		return ""
	}
	h, _ := hist[0].(map[string]any)
	tag, _, _ := unstructured.NestedString(h, "version", "tag")
	return tag
}

// deployedTags are the tags that Rollouts in the source's namespace, naming
// this source, currently run. The deprecated ReleaseSource is not covered.
// A cluster without the Rollout CRD has none.
func (r *ReleaseSourceReconciler) deployedTags(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject) (map[string]bool, error) {
	if rs.SourceKind() == kuberikcomv1alpha1.KindReleaseSource {
		return nil, nil
	}
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(rolloutGVK.GroupVersion().WithKind("RolloutList"))
	if err := r.Client.List(ctx, list, client.InNamespace(rs.GetNamespace())); err != nil {
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	out := map[string]bool{}
	for i := range list.Items {
		kind, name, ok := rolloutSource(&list.Items[i])
		if !ok || kind != rs.SourceKind() || name != rs.GetName() {
			continue
		}
		if tag := rolloutDeployedTag(&list.Items[i]); tag != "" {
			out[tag] = true
		}
	}
	return out, nil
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
		return [3]string{kind, name, rolloutDeployedTag(u)}
	}
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		UpdateFunc:  func(e event.UpdateEvent) bool { return key(e.ObjectOld) != key(e.ObjectNew) },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}
