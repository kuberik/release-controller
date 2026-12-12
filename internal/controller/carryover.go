package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	cat "github.com/kuberik/release-controller/internal/catalogue"
)

// The carry-over keeps each tag's firstSeen and preexisting across a rebuild
// (identity change), because the rebuild deletes the slices that hold them. It
// is a ConfigMap, not a ReleaseSlice: slices are selected by label and read by
// every consumer as the catalogue, and a ReleaseSlice is capped at 1000
// releases. A ConfigMap takes a few thousand entries (about 70 bytes each)
// well under its 1 MiB limit and needs nothing but a get/create/update/delete
// grant. It is owned by the ReleaseSource, so deleting the source removes it.
const (
	carryOverSuffix = "-carryover"
	carryOverKey    = "carryover.json"
)

// carryEntry is one tag of the carry-over; keys are short to save space.
type carryEntry struct {
	Tag         string    `json:"t"`
	FirstSeen   time.Time `json:"f"`
	Preexisting bool      `json:"p,omitempty"`
}

func carryOverName(rs *kuberikcomv1alpha1.ReleaseSource) string {
	return rs.Name + carryOverSuffix
}

// reader is the uncached reader: a cached ConfigMap Get would start a
// cluster-wide ConfigMap informer for one short-lived object.
func (r *ReleaseSourceReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// loadCarryOver returns the carry-over of a rebuild in progress, or nil.
func (r *ReleaseSourceReconciler) loadCarryOver(ctx context.Context, rs *kuberikcomv1alpha1.ReleaseSource) (map[string]cat.Carried, error) {
	var cm corev1.ConfigMap
	if err := r.reader().Get(ctx, client.ObjectKey{Namespace: rs.Namespace, Name: carryOverName(rs)}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if !metav1.IsControlledBy(&cm, rs) {
		return nil, nil
	}
	var entries []carryEntry
	if raw := cm.Data[carryOverKey]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &entries); err != nil {
			return nil, fmt.Errorf("carry-over %s is unreadable: %w", cm.Name, err)
		}
	}
	out := make(map[string]cat.Carried, len(entries))
	for _, e := range entries {
		out[e.Tag] = cat.Carried{FirstSeen: e.FirstSeen, Preexisting: e.Preexisting}
	}
	return out, nil
}

// saveCarryOver merges the releases of the old slices into the carry-over. An
// entry already there wins: it was saved from the catalogue before this
// rebuild began, while a slice written during the rebuild holds a value that
// was itself taken from the carry-over or is new. Never a replace.
func (r *ReleaseSourceReconciler) saveCarryOver(ctx context.Context, rs *kuberikcomv1alpha1.ReleaseSource, old []kuberikcomv1alpha1.ReleaseSlice) (map[string]cat.Carried, error) {
	carry, err := r.loadCarryOver(ctx, rs)
	if err != nil {
		return nil, err
	}
	exists := carry != nil
	if carry == nil {
		carry = map[string]cat.Carried{}
	}
	for _, s := range old {
		for _, rel := range s.Releases {
			if _, ok := carry[rel.Tag]; !ok {
				carry[rel.Tag] = cat.Carried{FirstSeen: rel.FirstSeen.Time.UTC(), Preexisting: rel.Preexisting}
			}
		}
	}
	entries := make([]carryEntry, 0, len(carry))
	for tag, c := range carry {
		entries = append(entries, carryEntry{Tag: tag, FirstSeen: c.FirstSeen, Preexisting: c.Preexisting})
	}
	raw, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: rs.Namespace, Name: carryOverName(rs)}}
	if !exists {
		cm.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(rs, kuberikcomv1alpha1.GroupVersion.WithKind("ReleaseSource"))}
		cm.Data = map[string]string{carryOverKey: string(raw)}
		if err := r.Create(ctx, cm); err == nil {
			return carry, nil
		} else if !apierrors.IsAlreadyExists(err) {
			return nil, err
		}
		// Written by an earlier attempt the reader did not show yet: merge.
		// A ConfigMap of that name that this source does not control is
		// someone else's: refuse it rather than retry forever.
		existing := &corev1.ConfigMap{}
		if err := r.reader().Get(ctx, client.ObjectKeyFromObject(cm), existing); err != nil {
			return nil, err
		}
		if !metav1.IsControlledBy(existing, rs) {
			return nil, fmt.Errorf("ConfigMap %s/%s exists and is not owned by ReleaseSource %s; delete or rename it so the catalogue can be rebuilt", existing.Namespace, existing.Name, rs.Name)
		}
		return r.saveCarryOver(ctx, rs, old)
	}
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(cm), cm); err != nil {
		return nil, err
	}
	cm.Data = map[string]string{carryOverKey: string(raw)}
	if err := r.Update(ctx, cm); err != nil {
		return nil, err
	}
	return carry, nil
}

// deleteCarryOver removes the carry-over once the rebuild is complete.
func (r *ReleaseSourceReconciler) deleteCarryOver(ctx context.Context, rs *kuberikcomv1alpha1.ReleaseSource) error {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: rs.Namespace, Name: carryOverName(rs)}}
	if err := r.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}
