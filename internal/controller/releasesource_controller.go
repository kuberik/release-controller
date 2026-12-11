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

package controller

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	cat "github.com/kuberik/release-controller/internal/catalogue"
	"github.com/kuberik/release-controller/internal/slicer"
	"github.com/kuberik/release-controller/internal/source"
)

const (
	// IdentityAnnotation is set on every slice and records the spec identity
	// (oci.image or imagePolicyRef name) the catalogue was built from.
	IdentityAnnotation = "kuberik.com/source-identity"

	lastSyncWriteEvery = 5 * time.Minute
	defaultInterval    = time.Minute
	defaultResolves    = 50
	syncingRequeue     = time.Second
	busyRequeue        = 5 * time.Second
)

// ReleaseSourceReconciler reconciles a ReleaseSource object
type ReleaseSourceReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// MaxReleasesPerSlice seals a slice at this many releases (1-1000).
	MaxReleasesPerSlice int
	// MaxSliceBytes seals a slice early once its encoded size reaches this.
	MaxSliceBytes int64
	// MaxResolvesPerSync bounds metadata resolutions per sync.
	MaxResolvesPerSync int
	// MaxConcurrentReconciles bounds concurrent ReleaseSource reconciles.
	MaxConcurrentReconciles int

	// SourceFactory builds the Source for a ReleaseSource. Nil means
	// source.Lookup("oci"). Tests inject a fake.
	SourceFactory source.Factory
	// APIReader is an uncached reader handed to the source factory, so the
	// manager starts no informers for ImagePolicy/ImageRepository/Secret.
	// Nil falls back to Client (tests).
	APIReader client.Reader
	// Recorder emits Events; defaulted in SetupWithManager, nil-safe.
	Recorder record.EventRecorder
	// Now is the clock; nil means time.Now.
	Now func() time.Time

	// mem is per-source memory that only saves work and noise (retry
	// backoff, the backfill walk position, the last TagsSkipped count). Losing
	// it on restart costs a few requests or one repeated Event, never
	// correctness: admission is decided from the catalogue and the listing.
	// rolloutsGated is set when the Rollout watch is wired by a manager: reads
	// of Rollouts then wait for rolloutsServed (the watch is up). Unset (tests,
	// direct use), Rollouts are read whenever they can be listed.
	rolloutsGated  bool
	rolloutsServed atomic.Bool

	memMu sync.Mutex
	mem   map[types.UID]*sourceMem
}

type backoffEntry struct {
	attempts int
	next     time.Time
}

type sourceMem struct {
	backoff     map[string]backoffEntry
	walk        cat.WalkMemory // backfill walk position; committed only after the slice write succeeded
	lastSkipped int
	// blockedID is the identity whose change was reported as blocked, so the
	// Warning fires on the transition, not on every retry.
	blockedID string
	// unresolvable are backfill tags already reported as TagUnresolvable.
	unresolvable map[string]bool
	// carry holds firstSeen of an earlier catalogue of this source (a rebuild
	// in progress, or the same-named ReleaseSource's slices). It lives across
	// the reconciles of a multi-batch rebuild and is dropped once the rebuild
	// is complete. Losing it (a restart mid-rebuild) restarts the clocks of the
	// tags not yet re-admitted, nothing else.
	carry map[string]time.Time
	// legacyLoaded: the same-named ReleaseSource slices were read once.
	legacyLoaded bool
	// emptyReported: the ReleasesEmpty Warning fired for the current empty result.
	emptyReported bool
	// rolloutsWarned: the Warning for unreadable Rollouts fired.
	rolloutsWarned bool
	// fullFetchFor is the set of missing deployed tags a full fetch was already
	// made for, so a tag the feed never lists does not defeat 304s.
	fullFetchFor string
}

const (
	backoffInitial = 10 * time.Second
	backoffMax     = time.Hour
)

// +kubebuilder:rbac:groups=kuberik.com,resources=releasesources,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kuberik.com,resources=releasesources/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kuberik.com,resources=releasesources/finalizers,verbs=update
// +kubebuilder:rbac:groups=kuberik.com,resources=releaseslices,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get
// +kubebuilder:rbac:groups="",resources=serviceaccounts/token,verbs=create
// +kubebuilder:rbac:groups=image.toolkit.fluxcd.io,resources=imagepolicies;imagerepositories,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *ReleaseSourceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *ReleaseSourceReconciler) event(obj runtime.Object, typ, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(obj, typ, reason, msg)
	}
}

func (r *ReleaseSourceReconciler) memFor(uid types.UID) *sourceMem {
	r.memMu.Lock()
	defer r.memMu.Unlock()
	if r.mem == nil {
		r.mem = map[types.UID]*sourceMem{}
	}
	m := r.mem[uid]
	if m == nil {
		m = &sourceMem{backoff: map[string]backoffEntry{}}
		r.mem[uid] = m
	}
	return m
}

func (r *ReleaseSourceReconciler) forgetMem(uid types.UID) {
	r.memMu.Lock()
	defer r.memMu.Unlock()
	delete(r.mem, uid)
}

// failed registers a failed resolve of tag and schedules its next attempt:
// exponential backoff from backoffInitial, capped at backoffMax.
func (m *sourceMem) failed(tag string, now time.Time) {
	e := m.backoff[tag]
	e.attempts++
	d := backoffInitial << (e.attempts - 1)
	if d > backoffMax || d <= 0 {
		d = backoffMax
	}
	e.next = now.Add(d)
	m.backoff[tag] = e
}

func (m *sourceMem) held(tag string, now time.Time) bool {
	e, ok := m.backoff[tag]
	return ok && now.Before(e.next)
}

// identity is what the catalogue was built from. OCI kinds: the spec's image
// or imagePolicyRef name and, for a reference, the repository the referenced
// objects resolve to now (a changed ImageRepository image is a new catalogue).
// The string is the same for a ReleaseSource and the OCIReleaseSource that
// replaces it, which is what lets the new kind read the old slices' firstSeen.
// HTTP: the URL's hash (the URL can carry a token; the identity sits on every
// slice).
func identity(obj kuberikcomv1alpha1.ReleaseSourceObject, src source.Source) string {
	var id string
	switch o := obj.(type) {
	case *kuberikcomv1alpha1.HTTPReleaseSource:
		i, _ := src.(source.Identifier)
		if i == nil {
			return ""
		}
		id = "url:" + i.Identity()
	case *kuberikcomv1alpha1.ReleaseSource:
		if o.Spec.OCI == nil {
			return ""
		}
		id = ociIdentity(o.Spec.OCI, src)
	case *kuberikcomv1alpha1.OCIReleaseSource:
		id = ociIdentity(o.Spec.OCISource(), src)
	default:
		return ""
	}
	// The effective policy, filterTags and exclusion list (OCI) or expression
	// and policy (HTTP) decide the order the stored sequences encode: a change
	// is a new catalogue.
	if f, ok := src.(source.Fingerprinter); ok && f.Fingerprint() != "" {
		id += "#" + f.Fingerprint()
	}
	return id
}

func ociIdentity(o *kuberikcomv1alpha1.OCISource, src source.Source) string {
	if o.ImagePolicyRef != nil {
		id := "imagePolicyRef:" + o.ImagePolicyRef.Name
		if i, ok := src.(source.Identifier); ok && i.Identity() != "" {
			id += "@" + i.Identity()
		}
		return id
	}
	return "image:" + o.Image
}

func jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.9 + 0.2*rand.Float64()))
}

func rejectedTag(r kuberikcomv1alpha1.Release) bool {
	_, ok := r.Metadata[slicer.RejectedKey]
	return ok
}

// Reconcile runs one sync of a (deprecated) ReleaseSource.
func (r *ReleaseSourceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var rs kuberikcomv1alpha1.ReleaseSource
	if err := r.Get(ctx, req.NamespacedName, &rs); err != nil {
		if apierrors.IsNotFound(err) {
			forgetMetrics(kuberikcomv1alpha1.KindReleaseSource, req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	return r.syncSource(ctx, &rs, syncKind{
		defaultInterval: defaultInterval,
		newSource: func(ctx context.Context, reader client.Reader) (source.Source, error) {
			factory := r.SourceFactory
			if factory == nil {
				var ferr error
				if factory, ferr = source.Lookup("oci"); ferr != nil {
					return nil, ferr
				}
			}
			return factory(ctx, reader, &rs)
		},
		decorate: func(st *kuberikcomv1alpha1.ReleaseSourceStatus, gen int64, now time.Time) {
			meta.SetStatusCondition(&st.Conditions, metav1.Condition{LastTransitionTime: metav1.NewTime(now), Type: kuberikcomv1alpha1.DeprecatedCondition, Status: metav1.ConditionTrue, Reason: "Replaced", Message: "ReleaseSource is deprecated and removed in the next release: use OCIReleaseSource (kind: OCIReleaseSource, the spec.oci fields moved to spec)", ObservedGeneration: gen})
		},
	})
}

// syncKind is what differs between the source kinds in one sync.
type syncKind struct {
	// defaultInterval applies when spec.interval is unset (the CRD default
	// normally fills it).
	defaultInterval time.Duration
	// newSource builds the kind's Source from the object; reader is the
	// uncached reader for secrets and referenced objects.
	newSource func(ctx context.Context, reader client.Reader) (source.Source, error)
	// decorate adds kind-specific conditions to the new status (nil: none).
	decorate func(st *kuberikcomv1alpha1.ReleaseSourceStatus, generation int64, now time.Time)
	// carryLegacy: on the first build, read firstSeen from the same-named
	// ReleaseSource's slices (OCIReleaseSource only).
	carryLegacy bool
}

// syncSource runs one sync of a source object of any kind (design §3, §3a).
func (r *ReleaseSourceReconciler) syncSource(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject, kind syncKind) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	if !rs.GetDeletionTimestamp().IsZero() || rs.SourceSuspend() {
		forgetMetrics(rs.SourceKind(), rs.GetNamespace(), rs.GetName())
		if !rs.GetDeletionTimestamp().IsZero() {
			r.forgetMem(rs.GetUID())
		}
		return ctrl.Result{}, nil
	}
	defer observeSync(rs, time.Now())
	interval := kind.defaultInterval
	if iv := rs.SourceInterval(); iv != nil {
		interval = iv.Duration
	}
	if interval <= 0 {
		interval = kind.defaultInterval
	}
	now := r.now()
	st := rs.SourceStatus().DeepCopy()
	st.ObservedGeneration = rs.GetGeneration()
	if kind.decorate != nil {
		kind.decorate(st, rs.GetGeneration(), now)
	}
	mem := r.memFor(rs.GetUID())

	existing, err := r.listSlices(ctx, rs)
	if err != nil {
		return ctrl.Result{}, err
	}

	// The new configuration must build before anything is deleted.
	var reader client.Reader = r.Client
	if r.APIReader != nil {
		reader = r.APIReader
	}
	src, err := kind.newSource(ctx, reader)
	if err != nil {
		r.event(rs, "Warning", "ConfigInvalid", err.Error())
		return r.fail(ctx, rs, st, interval, kuberikcomv1alpha1.ReadyCondition, "ConfigInvalid", err.Error())
	}

	// Identity change: the catalogue belongs to a different source. Validate
	// the new one with a real listing first; a broken new config keeps the
	// old catalogue serving.
	id := identity(rs, src)
	var pre *source.DiscoverResult
	for _, s := range existing {
		old, ok := s.Annotations[IdentityAnnotation]
		if !ok || old == id {
			continue
		}
		dres, derr := src.Discover(ctx, "")
		if errors.Is(derr, source.ErrBusy) {
			return ctrl.Result{RequeueAfter: jitter(busyRequeue)}, nil
		}
		if derr != nil {
			if mem.blockedID != id {
				mem.blockedID = id
				r.event(rs, "Warning", "IdentityChangeBlocked", fmt.Sprintf("source identity changed from %q to %q but the new source cannot be listed, keeping the old catalogue: %v", old, id, derr))
			}
			return r.unreachable(ctx, rs, st, now, interval, true, derr)
		}
		pre = &dres
		// Keep every tag's firstSeen: editing the expression or policy must not
		// restart anyone's cooldown clock. Merged into any carry already held
		// (a second identity change mid-rebuild), never replacing it.
		mem.carry = mergeFirstSeen(mem.carry, firstSeenOf(existing))
		// Persist the reset before any slice is deleted or written: a rebuild
		// that dies after its first batch must not leave a stored
		// backfillComplete=true next to a part-built catalogue.
		st.Cursor, st.Newest, st.Artifact, st.Count, st.SliceCount, st.OpenSlice, st.BackfillComplete = "", nil, nil, 0, 0, "", false
		if err := r.persist(ctx, rs, st); err != nil {
			return ctrl.Result{}, err
		}
		for i := range existing {
			if err := r.Delete(ctx, &existing[i]); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
		r.event(rs, "Normal", "IdentityChanged", fmt.Sprintf("source identity changed from %q to %q; catalogue rebuilt", old, id))
		existing = nil
		mem.backoff, mem.walk = map[string]backoffEntry{}, cat.WalkMemory{}
		break
	}

	// First build of an OCIReleaseSource next to the ReleaseSource it replaces:
	// read (never write) the old slices' firstSeen for the same identity.
	if kind.carryLegacy && !mem.legacyLoaded && !st.BackfillComplete {
		legacy, lerr := r.legacyFirstSeen(ctx, rs, id)
		if lerr != nil {
			return ctrl.Result{}, lerr
		}
		mem.legacyLoaded = true
		mem.carry = mergeFirstSeen(mem.carry, legacy)
	}

	// A catalogue that is empty at sync start (first sync, or every slice
	// deleted to rebuild) is rebuilt from scratch: the stored progress must say
	// so before the first slice is written.
	if len(existing) == 0 && (st.BackfillComplete || st.Count != 0 || st.SliceCount != 0 || st.OpenSlice != "" || st.Newest != nil) {
		st.Cursor, st.Newest, st.Artifact, st.Count, st.SliceCount, st.OpenSlice, st.BackfillComplete = "", nil, nil, 0, 0, "", false
		if err := r.persist(ctx, rs, st); err != nil {
			return ctrl.Result{}, err
		}
		mem.walk = cat.WalkMemory{}
	}

	mem.blockedID = ""
	catalogue := slicer.Merge(existing)
	// Tags that Rollouts run: admitted by a (re)build even outside retention,
	// and never dropped by retention.
	required, rerr := r.deployedTags(ctx, rs, mem)
	if rerr != nil {
		return ctrl.Result{}, rerr
	}
	missingRequired := 0
	inCatalogue := make(map[string]bool, len(catalogue))
	for _, c := range catalogue {
		inCatalogue[c.Tag] = true
	}
	for tag := range required {
		if !inCatalogue[tag] {
			missingRequired++
		}
	}
	repairable := 0
	for _, c := range catalogue {
		if c.MetadataUnresolved && !rejectedTag(c) {
			repairable++
		}
	}

	// 1. Discover. While work is pending, ignore the cursor.
	var dres source.DiscoverResult
	if pre != nil {
		dres = *pre
	} else {
		cursor := st.Cursor
		if meta.IsStatusConditionTrue(st.Conditions, kuberikcomv1alpha1.SyncingCondition) {
			cursor = ""
		}
		var derr error
		dres, derr = src.Discover(ctx, cursor)
		if errors.Is(derr, source.ErrBusy) {
			return ctrl.Result{RequeueAfter: jitter(busyRequeue)}, nil
		}
		if derr != nil {
			log.Info("discover failed", "error", derr.Error())
			return r.unreachable(ctx, rs, st, now, interval, len(existing) > 0, derr)
		}
	}
	if missingRequired == 0 {
		mem.fullFetchFor = ""
	}
	if dres.NotModified && missingRequired > 0 && (!st.BackfillComplete || mem.fullFetchFor != missingKey(required, inCatalogue)) {
		// A Rollout runs a tag the catalogue lacks: the 304 has no listing to
		// look for it in, so fetch in full while the backfill is incomplete, and
		// once per set of missing tags after that (a tag the feed never lists
		// must not defeat conditional requests).
		mem.fullFetchFor = missingKey(required, inCatalogue)
		full, derr := src.Discover(ctx, "")
		if errors.Is(derr, source.ErrBusy) {
			return ctrl.Result{RequeueAfter: jitter(busyRequeue)}, nil
		}
		if derr != nil {
			return r.unreachable(ctx, rs, st, now, interval, len(existing) > 0, derr)
		}
		dres = full
	}
	if ts, ok := src.(source.TagSkipper); ok {
		n := ts.SkippedLongTags()
		if n > 0 && n != mem.lastSkipped {
			r.event(rs, "Warning", "TagsSkipped", fmt.Sprintf("%d tags skipped: longer than 128 characters", n))
		}
		mem.lastSkipped = n
	}
	meta.SetStatusCondition(&st.Conditions, metav1.Condition{LastTransitionTime: metav1.NewTime(r.now()), Type: kuberikcomv1alpha1.SourceReachableCondition, Status: metav1.ConditionTrue, Reason: "Reachable", Message: "source listed", ObservedGeneration: rs.GetGeneration()})
	// A valid but empty result next to a non-empty catalogue usually means the
	// feed changed shape and the filter now matches nothing.
	if rs.SourceKind() == kuberikcomv1alpha1.KindHTTPReleaseSource && !dres.NotModified {
		switch {
		case len(dres.Refs) == 0 && len(catalogue) > 0:
			if !mem.emptyReported {
				mem.emptyReported = true
				r.event(rs, "Warning", "ReleasesEmpty", "the releases expression returned no releases but the catalogue holds some; the feed may have changed shape")
			}
		case len(dres.Refs) > 0:
			mem.emptyReported = false
		}
	}

	if dres.NotModified && repairable == 0 && st.BackfillComplete && len(catalogue) > 0 {
		meta.SetStatusCondition(&st.Conditions, metav1.Condition{LastTransitionTime: metav1.NewTime(r.now()), Type: kuberikcomv1alpha1.SyncingCondition, Status: metav1.ConditionFalse, Reason: "Idle", Message: "nothing to resolve", ObservedGeneration: rs.GetGeneration()})
		r.setReady(st, rs.GetGeneration(), true, "Synced", "catalogue is current")
		if st.LastSyncTime == nil || now.Sub(st.LastSyncTime.Time) >= lastSyncWriteEvery {
			st.LastSyncTime = &metav1.Time{Time: now}
		}
		return r.finish(ctx, rs, st, interval, 0)
	}

	budget := r.MaxResolvesPerSync
	if budget <= 0 {
		budget = defaultResolves
	}
	retDays, minCount := retention(rs)
	resolver := func(ref source.Ref) cat.Resolved {
		rel, rerr := src.Resolve(ctx, ref)
		if rerr != nil {
			resolveErrors.WithLabelValues(sourceKind(rs), rs.GetNamespace(), rs.GetName()).Inc()
			log.Info("resolve failed", "tag", ref.Tag, "error", rerr.Error())
			return cat.Resolved{Release: kuberikcomv1alpha1.Release{Tag: ref.Tag, MetadataUnresolved: true}, Rejected: rerr.Error()}
		}
		out := cat.Resolved{Release: rel}
		if rej, ok := src.(source.Rejecter); ok {
			if msg, rejected := rej.Rejection(ref.Tag); rejected {
				out.Rejected = msg
			}
		}
		if rel.MetadataUnresolved {
			resolveErrors.WithLabelValues(sourceKind(rs), rs.GetNamespace(), rs.GetName()).Inc()
		}
		return out
	}

	// 2. Repairs: unresolved catalogue entries, per-tag backoff, at most a
	// quarter of the budget so they cannot starve admission.
	refByTag := map[string]source.Ref{}
	for _, ref := range dres.Refs {
		refByTag[ref.Tag] = ref
	}
	var repairs []kuberikcomv1alpha1.Release
	repairBudget := budget / 4
	if repairBudget < 1 {
		repairBudget = 1
	}
	used, repairLeft := 0, 0
	for i := len(catalogue) - 1; i >= 0; i-- { // newest first
		c := catalogue[i]
		if !c.MetadataUnresolved || rejectedTag(c) {
			continue
		}
		if mem.held(c.Tag, now) {
			continue
		}
		if used >= repairBudget {
			repairLeft++
			continue
		}
		ref, ok := refByTag[c.Tag]
		if !ok {
			ref = source.Ref{Tag: c.Tag}
		}
		out := resolver(ref)
		used++
		rel := out.Release
		rel.Tag = c.Tag
		switch {
		case out.Rejected != "":
			rel.MetadataUnresolved, rel.Requires, rel.Created = true, nil, metav1.Time{}
			rel.Metadata = map[string]string{slicer.RejectedKey: out.Rejected}
			repairs = append(repairs, rel)
			delete(mem.backoff, c.Tag)
			r.event(rs, "Warning", "MetadataRejected", fmt.Sprintf("%s: %s", c.Tag, out.Rejected))
		case rel.MetadataUnresolved:
			mem.failed(c.Tag, now)
		default:
			repairs = append(repairs, rel)
			delete(mem.backoff, c.Tag)
		}
	}

	// 3. Admission: incremental above the catalogue maximum, then backfill
	// below its minimum (shared with hack/parity).
	minTag := ""
	if len(catalogue) > 0 {
		minTag = catalogue[0].Tag
	}
	walkAfter := mem.walk.After(minTag)
	admitBudget := budget - used
	if admitBudget <= 0 {
		admitBudget = -1 // spent by repairs; 0 would mean unlimited
	}
	res := cat.Admit(cat.State{Catalogue: catalogue, BackfillComplete: st.BackfillComplete}, dres.Refs, cat.Config{
		Less:             src.Less,
		Resolve:          resolver,
		Budget:           admitBudget,
		Days:             retDays,
		MinCount:         int(minCount),
		Now:              now,
		WalkAfter:        walkAfter,
		CarriedFirstSeen: mem.carry,
		Required:         required,
		Held:             func(tag string) bool { return mem.held(tag, now) },
		Attempts:         func(tag string) int { return mem.backoff[tag].attempts },
	})
	// A listing with nothing in it has no older tags to walk to: the backfill is
	// complete (a 304 is not an empty listing). Otherwise an empty repository
	// would hold the Rollouts that wait for backfillComplete forever.
	if !dres.NotModified && len(dres.Refs) == 0 {
		res.BackfillComplete = true
	}
	for _, tag := range res.Transient {
		mem.failed(tag, now)
	}
	for _, tag := range res.Retry {
		mem.failed(tag, now)
	}
	for _, tag := range res.Unresolvable {
		if mem.unresolvable == nil {
			mem.unresolvable = map[string]bool{}
		}
		if !mem.unresolvable[tag] {
			mem.unresolvable[tag] = true
			r.event(rs, "Warning", "TagUnresolvable", fmt.Sprintf("%s: metadata could not be resolved after %d attempts; excluded from the backfilled catalogue", tag, cat.MaxAttempts))
		}
	}
	for _, rj := range res.Rejections {
		r.event(rs, "Warning", "MetadataRejected", fmt.Sprintf("%s: %s", rj.Tag, rj.Reason))
	}
	leftover := res.Leftover + repairLeft

	// 4. Plan and apply.
	cfg := slicer.Config{
		Namespace:     rs.GetNamespace(),
		Source:        rs.GetName(),
		Owner:         *metav1.NewControllerRef(rs, kuberikcomv1alpha1.GroupVersion.WithKind(rs.SourceKind())),
		KindLetter:    kuberikcomv1alpha1.SliceKindLetter(rs.SourceKind()),
		Kind:          kuberikcomv1alpha1.SliceKindLabelValue(rs.SourceKind()),
		Annotations:   map[string]string{IdentityAnnotation: id},
		NextIndex:     st.NextSliceIndex,
		Now:           now,
		RetentionDays: retDays,
		MinCount:      int(minCount),
		MaxPerSlice:   r.MaxReleasesPerSlice,
		MaxBytes:      r.MaxSliceBytes,
		Protected:     required,
	}
	plan := slicer.Compute(slicer.Input{Existing: existing, New: res.Admitted, Repairs: repairs}, cfg)
	for _, tag := range plan.RepairsRejected {
		delete(mem.backoff, tag)
		r.event(rs, "Warning", "MetadataRejected", fmt.Sprintf("%s: resolved metadata would grow its slice over the size limit", tag))
	}
	if err := slicer.CheckSequences(plan.Final); err != nil {
		// Surface the refusal: Ready=False, one Warning on the transition,
		// nothing written. Retry soon (a stale list can clear on its own).
		if c := meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.ReadyCondition); c == nil || c.Reason != "SequenceCollision" {
			r.event(rs, "Warning", "SequenceCollision", err.Error())
		}
		r.setReady(st, rs.GetGeneration(), false, "SequenceCollision", "refusing to write: "+err.Error())
		retry := interval
		if retry > time.Minute {
			retry = time.Minute
		}
		return r.finish(ctx, rs, st, interval, retry)
	}
	if conflict, err := r.apply(ctx, rs.GetNamespace(), plan); err != nil {
		return ctrl.Result{}, err
	} else if conflict {
		return ctrl.Result{RequeueAfter: syncingRequeue}, nil
	}

	// 5. Status from the post-plan state. The walk memory advances only now:
	// the batch it skips past is stored.
	final := slicer.Merge(plan.Final)
	newMin := ""
	if len(final) > 0 {
		newMin = final[0].Tag
	}
	mem.walk = mem.walk.Next(walkAfter, res, newMin)
	st.Count = int32(len(final))
	releasesGauge.WithLabelValues(sourceKind(rs), rs.GetNamespace(), rs.GetName()).Set(float64(len(final)))
	slicesGauge.WithLabelValues(sourceKind(rs), rs.GetNamespace(), rs.GetName()).Set(float64(len(plan.Final)))
	st.SliceCount = int32(len(plan.Final))
	st.OpenSlice = ""
	for _, s := range plan.Final {
		if !s.Sealed {
			st.OpenSlice = s.Name
		}
	}
	st.NextSliceIndex = plan.NextIndex
	st.BackfillComplete = res.BackfillComplete
	if len(final) == 0 {
		st.Newest, st.Artifact = nil, nil
		meta.RemoveStatusCondition(&st.Conditions, kuberikcomv1alpha1.RevisionFoundCondition)
	} else {
		newest := final[len(final)-1] // highest sequence = newest under the policy
		prevTag := ""
		if st.Newest != nil {
			prevTag = st.Newest.Tag
		}
		if st.Newest == nil || st.Newest.Tag != newest.Tag || st.Artifact == nil {
			if ap, ok := src.(source.ArtifactProvider); ok {
				if a, aerr := ap.Artifact(ctx, newest); aerr == nil && a != nil {
					st.Artifact = a
				}
			}
		}
		created := newest.Created
		ref := &kuberikcomv1alpha1.ReleaseRef{Tag: newest.Tag, Created: &created}
		if newest.Revision != nil {
			ref.Revision = *newest.Revision
		}
		st.Newest = ref
		r.setRevisionFound(rs, st, newest, prevTag)
	}
	pending := leftover > 0 || res.Waiting
	if !pending {
		st.Cursor = dres.Cursor
		if res.BackfillComplete {
			mem.carry = nil
		}
	}
	if pending {
		reason, msg := "ResolveBudget", fmt.Sprintf("%d tags left to resolve", leftover)
		if res.Waiting && leftover == 0 {
			reason, msg = "Backoff", "waiting to retry a tag that failed to resolve"
		}
		meta.SetStatusCondition(&st.Conditions, metav1.Condition{LastTransitionTime: metav1.NewTime(r.now()), Type: kuberikcomv1alpha1.SyncingCondition, Status: metav1.ConditionTrue, Reason: reason, Message: msg, ObservedGeneration: rs.GetGeneration()})
	} else {
		meta.SetStatusCondition(&st.Conditions, metav1.Condition{LastTransitionTime: metav1.NewTime(r.now()), Type: kuberikcomv1alpha1.SyncingCondition, Status: metav1.ConditionFalse, Reason: "Idle", Message: "nothing to resolve", ObservedGeneration: rs.GetGeneration()})
	}
	r.setReady(st, rs.GetGeneration(), true, "Synced", "catalogue is current")
	if !plan.Empty() || st.LastSyncTime == nil || now.Sub(st.LastSyncTime.Time) >= lastSyncWriteEvery {
		st.LastSyncTime = &metav1.Time{Time: now}
	}

	// Requeue: at once only while budget-limited admission made progress;
	// otherwise at the soonest retry of a backed-off tag, never sooner than
	// 1 s and never later than the interval.
	if leftover > 0 && (len(res.Admitted) > 0 || len(repairs) > 0) {
		return r.finish(ctx, rs, st, interval, syncingRequeue)
	}
	var soonest time.Time
	for _, c := range final {
		if c.MetadataUnresolved && !rejectedTag(c) {
			if e, ok := mem.backoff[c.Tag]; ok && (soonest.IsZero() || e.next.Before(soonest)) {
				soonest = e.next
			}
		}
	}
	for _, tag := range res.Retry {
		if e, ok := mem.backoff[tag]; ok && (soonest.IsZero() || e.next.Before(soonest)) {
			soonest = e.next
		}
	}
	if !soonest.IsZero() {
		d := soonest.Sub(now)
		if d < time.Second {
			d = time.Second
		}
		if d < interval {
			return r.finish(ctx, rs, st, interval, d)
		}
	}
	return r.finish(ctx, rs, st, interval, 0)
}

func retention(rs kuberikcomv1alpha1.ReleaseSourceObject) (days int32, minCount int32) {
	days, minCount = 7, 30
	ret := rs.SourceRetention()
	if ret.Days != nil {
		days = *ret.Days
	}
	if ret.MinCount != nil {
		minCount = *ret.MinCount
	}
	return
}

// firstSeenOf is the tag -> firstSeen map of a set of slices.
func firstSeenOf(slices []kuberikcomv1alpha1.ReleaseSlice) map[string]time.Time {
	out := map[string]time.Time{}
	for _, c := range slicer.Merge(slices) {
		if !c.FirstSeen.IsZero() {
			out[c.Tag] = c.FirstSeen.Time
		}
	}
	return out
}

// mergeFirstSeen adds b to a; an entry already in a (older knowledge) wins.
func mergeFirstSeen(a, b map[string]time.Time) map[string]time.Time {
	if a == nil {
		a = map[string]time.Time{}
	}
	for k, v := range b {
		if _, ok := a[k]; !ok {
			a[k] = v
		}
	}
	return a
}

// legacyFirstSeen reads, without writing or owning anything, firstSeen of the
// tags in the same-named deprecated ReleaseSource's slices, when their identity
// is the one this source builds. It is what keeps cooldown ages across the
// rename to OCIReleaseSource (the two-step rename keeps the old slices around
// until this source reports backfillComplete).
func (r *ReleaseSourceReconciler) legacyFirstSeen(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject, id string) (map[string]time.Time, error) {
	var reader client.Reader = r.Client
	if r.APIReader != nil {
		reader = r.APIReader
	}
	var list kuberikcomv1alpha1.ReleaseSliceList
	if err := reader.List(ctx, &list, client.InNamespace(rs.GetNamespace()), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: rs.GetName()}); err != nil {
		return nil, err
	}
	var old []kuberikcomv1alpha1.ReleaseSlice
	for _, s := range list.Items {
		if _, kinded := s.Labels[kuberikcomv1alpha1.ReleaseSourceKindLabel]; kinded || s.Source != rs.GetName() || s.Annotations[IdentityAnnotation] != id {
			continue
		}
		if o := metav1.GetControllerOf(&s); o == nil || o.Kind != kuberikcomv1alpha1.KindReleaseSource {
			continue
		}
		old = append(old, s)
	}
	return firstSeenOf(old), nil
}

// listSlices reads the source's slices through the uncached API reader (a
// handful of objects): admission numbers sequences from the truth, not from an
// informer that may not have seen the previous write yet.
func (r *ReleaseSourceReconciler) listSlices(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject) ([]kuberikcomv1alpha1.ReleaseSlice, error) {
	var reader client.Reader = r.Client
	if r.APIReader != nil {
		reader = r.APIReader
	}
	var list kuberikcomv1alpha1.ReleaseSliceList
	if err := reader.List(ctx, &list, client.InNamespace(rs.GetNamespace()), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: rs.GetName()}); err != nil {
		return nil, err
	}
	// Select by name only and filter the kind in memory: a selector cannot say
	// "equal or absent" (the deprecated ReleaseSource writes no kind label).
	wantKind := kuberikcomv1alpha1.SliceKindLabelValue(rs.SourceKind())
	var out []kuberikcomv1alpha1.ReleaseSlice
	for _, s := range list.Items {
		if s.Labels[kuberikcomv1alpha1.ReleaseSourceKindLabel] != wantKind {
			continue
		}
		if metav1.IsControlledBy(&s, rs) {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// apply writes the plan: updates first (the seal), then creates, then
// deletes. A crash between update and create leaves overflow releases out of
// the catalogue; they are "new" again next sync, never duplicated. conflict
// reports a stale-cache conflict to retry.
func (r *ReleaseSourceReconciler) apply(ctx context.Context, ns string, p slicer.Plan) (conflict bool, err error) {
	for i := range p.Updates {
		if err := r.Update(ctx, &p.Updates[i]); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
	}
	for i := range p.Creates {
		if err := r.Create(ctx, &p.Creates[i]); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return true, nil
			}
			return false, err
		}
	}
	for _, name := range p.Deletes {
		obj := &kuberikcomv1alpha1.ReleaseSlice{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
		if err := r.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return false, nil
}

// setRevisionFound records whether the newest release names its commit.
// Without one, environment-controller posts no GitHub deployment for it and
// waves skip it, so the condition and a Warning Event (once per newest tag)
// say which tag and what to add. An unresolved newest release is left alone:
// its metadata is not known yet.
func (r *ReleaseSourceReconciler) setRevisionFound(rs kuberikcomv1alpha1.ReleaseSourceObject, st *kuberikcomv1alpha1.ReleaseSourceStatus, newest kuberikcomv1alpha1.Release, prevTag string) {
	if newest.MetadataUnresolved {
		return
	}
	cond := metav1.Condition{LastTransitionTime: metav1.NewTime(r.now()), Type: kuberikcomv1alpha1.RevisionFoundCondition, ObservedGeneration: rs.GetGeneration()}
	if newest.Revision != nil {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, "Found", fmt.Sprintf("newest release %s has revision %s", newest.Tag, *newest.Revision)
	} else {
		cond.Status, cond.Reason = metav1.ConditionFalse, "RevisionMissing"
		if rs.SourceKind() == kuberikcomv1alpha1.KindHTTPReleaseSource {
			cond.Message = fmt.Sprintf("newest release %s has no revision, so GitHub deployments and waves skip it; "+
				"have the `releases` expression return a \"revision\" key", newest.Tag)
		} else {
			cond.Message = fmt.Sprintf("newest release %s has no org.opencontainers.image.revision, so GitHub deployments and waves skip it; "+
				"set it to the commit SHA when building the image (an annotation, or a config label as docker/metadata-action sets)", newest.Tag)
		}
		if newest.Tag != prevTag {
			r.event(rs, "Warning", "RevisionMissing", cond.Message)
		}
	}
	meta.SetStatusCondition(&st.Conditions, cond)
}

func (r *ReleaseSourceReconciler) setReady(st *kuberikcomv1alpha1.ReleaseSourceStatus, gen int64, ok bool, reason, msg string) {
	status := metav1.ConditionTrue
	if !ok {
		status = metav1.ConditionFalse
	}
	meta.SetStatusCondition(&st.Conditions, metav1.Condition{LastTransitionTime: metav1.NewTime(r.now()), Type: kuberikcomv1alpha1.ReadyCondition, Status: status, Reason: reason, Message: msg, ObservedGeneration: gen})
}

// persist writes status now (rebuild start) so later slice writes are never
// ahead of the stored progress. A failure, a conflict included, is returned.
func (r *ReleaseSourceReconciler) persist(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject, st *kuberikcomv1alpha1.ReleaseSourceStatus) error {
	if apiequality.Semantic.DeepEqual(*rs.SourceStatus(), *st) {
		return nil
	}
	*rs.SourceStatus() = *st.DeepCopy()
	return r.Status().Update(ctx, rs.(client.Object))
}

// finish writes status only if it changed and schedules the next sync.
func (r *ReleaseSourceReconciler) finish(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject, st *kuberikcomv1alpha1.ReleaseSourceStatus, interval, requeue time.Duration) (ctrl.Result, error) {
	if !apiequality.Semantic.DeepEqual(*rs.SourceStatus(), *st) {
		*rs.SourceStatus() = *st
		if err := r.Status().Update(ctx, rs.(client.Object)); err != nil {
			return ctrl.Result{}, err
		}
	}
	if requeue > 0 {
		return ctrl.Result{RequeueAfter: requeue}, nil
	}
	return ctrl.Result{RequeueAfter: jitter(interval)}, nil
}

// fail records bad config: Ready=False, no slice writes.
func (r *ReleaseSourceReconciler) fail(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject, st *kuberikcomv1alpha1.ReleaseSourceStatus, interval time.Duration, _ string, reason, msg string) (ctrl.Result, error) {
	r.setReady(st, rs.GetGeneration(), false, reason, msg)
	return r.finish(ctx, rs, st, interval, 0)
}

// unreachable keeps the catalogue. Ready stays True (reason Stale) until
// 3 x interval after the first failure, then goes False. The failure start is
// the SourceReachable condition's transition time, which is write-free. The
// reason is the source's own (Unreachable, ExpressionFailed, InvalidReleases,
// ...), so a feed that answers but no longer fits its expression reads as what
// it is.
func (r *ReleaseSourceReconciler) unreachable(ctx context.Context, rs kuberikcomv1alpha1.ReleaseSourceObject, st *kuberikcomv1alpha1.ReleaseSourceStatus, now time.Time, interval time.Duration, haveCatalogue bool, derr error) (ctrl.Result, error) {
	reason := source.ReasonOf(derr)
	meta.SetStatusCondition(&st.Conditions, metav1.Condition{LastTransitionTime: metav1.NewTime(r.now()), Type: kuberikcomv1alpha1.SourceReachableCondition, Status: metav1.ConditionFalse, Reason: reason, Message: derr.Error(), ObservedGeneration: rs.GetGeneration()})
	c := meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.SourceReachableCondition)
	since := c.LastTransitionTime.Time
	if haveCatalogue && now.Sub(since) < 3*interval {
		msg := "source unreachable; serving the last catalogue"
		if reason != source.UnreachableReason {
			msg = fmt.Sprintf("last sync failed (%s); serving the last catalogue", reason)
		}
		r.setReady(st, rs.GetGeneration(), true, "Stale", msg)
	} else {
		readyReason := reason
		if reason == source.UnreachableReason {
			readyReason = "SourceUnreachable"
		}
		r.setReady(st, rs.GetGeneration(), false, readyReason, derr.Error())
	}
	return r.finish(ctx, rs, st, interval, 0)
}

// SetupWithManager sets up the controller with the Manager. Owned slices are
// watched for deletion only: a deleted slice must be re-filled, while our own
// creates and updates must not trigger a registry listing.
func (r *ReleaseSourceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return r.setupKind(mgr, &kuberikcomv1alpha1.ReleaseSource{}, "releasesource", r, "")
}

// setupKind registers one controller for a source kind on the manager. Each
// kind has its own controller and workers.
//
// watchRolloutsFor, when not empty, also watches Rollouts and maps each to the
// source of that kind it names, so a newly deployed tag is protected from
// retention at once. The watch starts once listing Rollouts works, which may be
// later than the manager (the Rollout CRD installed afterwards, RBAC fixed).
func (r *ReleaseSourceReconciler) setupKind(mgr ctrl.Manager, forObj client.Object, name string, rec reconcile.Reconciler, watchRolloutsFor string) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorderFor("release-controller") //nolint:staticcheck // SA1019: Recorder is a record.EventRecorder; moving to the events.k8s.io API also changes the RBAC the chart grants
	}
	deleteOnly := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
	}
	conc := r.MaxConcurrentReconciles
	if conc <= 0 {
		conc = 1
	}
	b := ctrl.NewControllerManagedBy(mgr).
		For(forObj, builder.WithPredicates(sourceChangedPredicate())).
		Owns(&kuberikcomv1alpha1.ReleaseSlice{}, builder.WithPredicates(deleteOnly)).
		WithOptions(controller.Options{MaxConcurrentReconciles: conc}).
		Named(name)
	c, err := b.Build(rec)
	if err != nil {
		return err
	}
	if watchRolloutsFor != "" {
		r.rolloutsGated = true
		return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			return r.watchRolloutsWhenReadable(ctx, mgr, c, watchRolloutsFor)
		}))
	}
	return nil
}

// sourceChangedPredicate lets spec (generation) and annotation changes of a
// ReleaseSource through but not status-only updates: the reconciler writes its
// own status, and a registry listing per status write would loop.
func sourceChangedPredicate() predicate.Predicate {
	return predicate.Or(predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{})
}
