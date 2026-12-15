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
	"sort"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

// feedSource is a source whose listing carries the full release, like the HTTP
// source: refs have a Partial and Resolve returns it.
type feedSource struct {
	mu       sync.Mutex
	rels     []kuberikcomv1alpha1.Release
	err      error
	ident    string
	fp       string
	resolves int
}

func (f *feedSource) set(tags ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rels = nil
	for _, t := range tags {
		f.rels = append(f.rels, kuberikcomv1alpha1.Release{Tag: t, Created: metav1.NewTime(baseTime)})
	}
}

func (f *feedSource) Discover(context.Context, string) (source.DiscoverResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return source.DiscoverResult{}, f.err
	}
	refs := make([]source.Ref, 0, len(f.rels))
	for i := range f.rels {
		rel := f.rels[i]
		refs = append(refs, source.Ref{Tag: rel.Tag, Partial: &rel})
	}
	return source.DiscoverResult{Refs: refs}, nil
}

func (f *feedSource) Resolve(_ context.Context, ref source.Ref) (source.Release, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resolves++
	return *ref.Partial, nil
}
func (f *feedSource) Less(a, b source.Release) bool { return a.Tag < b.Tag }
func (f *feedSource) Identity() string              { return f.ident }
func (f *feedSource) Fingerprint() string           { return f.fp }

var _ = Describe("Source kinds (OCIReleaseSource, HTTPReleaseSource)", func() {
	const ns = "default"
	var (
		ctx   = context.Background()
		rec   *record.FakeRecorder
		clock time.Time
		core  *ReleaseSourceReconciler
		name  string
		seq   int
		feed  *feedSource
		oci   *fakeSource
		ociR  *OCIReleaseSourceReconciler
		httpR *HTTPReleaseSourceReconciler
	)

	key := func() types.NamespacedName { return types.NamespacedName{Name: name, Namespace: ns} }
	pol := &kuberikcomv1alpha1.OrderPolicy{Alphabetical: &kuberikcomv1alpha1.AlphabeticalPolicy{}}
	createHTTP := func(mut func(*kuberikcomv1alpha1.HTTPReleaseSource)) *kuberikcomv1alpha1.HTTPReleaseSource {
		h := &kuberikcomv1alpha1.HTTPReleaseSource{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: kuberikcomv1alpha1.HTTPReleaseSourceSpec{
				URL: "https://feed.example.com/releases.json", Releases: "body", Policy: pol,
				Retention: kuberikcomv1alpha1.Retention{Days: ptr.To[int32](7), MinCount: ptr.To[int32](3)},
			},
		}
		if mut != nil {
			mut(h)
		}
		Expect(k8sClient.Create(ctx, h)).To(Succeed())
		return h
	}
	createOCI := func(mut func(*kuberikcomv1alpha1.OCIReleaseSource)) *kuberikcomv1alpha1.OCIReleaseSource {
		o := &kuberikcomv1alpha1.OCIReleaseSource{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: kuberikcomv1alpha1.OCIReleaseSourceSpec{
				Image: "example.com/app", Policy: pol,
				Retention: kuberikcomv1alpha1.Retention{Days: ptr.To[int32](7), MinCount: ptr.To[int32](3)},
			},
		}
		if mut != nil {
			mut(o)
		}
		Expect(k8sClient.Create(ctx, o)).To(Succeed())
		return o
	}
	syncHTTP := func() {
		_, err := httpR.Reconcile(ctx, reconcile.Request{NamespacedName: key()})
		Expect(err).NotTo(HaveOccurred())
	}
	syncOCI := func() {
		_, err := ociR.Reconcile(ctx, reconcile.Request{NamespacedName: key()})
		Expect(err).NotTo(HaveOccurred())
	}
	syncOld := func() {
		_, err := core.Reconcile(ctx, reconcile.Request{NamespacedName: key()})
		Expect(err).NotTo(HaveOccurred())
	}
	getHTTP := func() kuberikcomv1alpha1.ReleaseSourceStatus {
		h := &kuberikcomv1alpha1.HTTPReleaseSource{}
		Expect(k8sClient.Get(ctx, key(), h)).To(Succeed())
		return h.Status
	}
	getOCI := func() kuberikcomv1alpha1.ReleaseSourceStatus {
		o := &kuberikcomv1alpha1.OCIReleaseSource{}
		Expect(k8sClient.Get(ctx, key(), o)).To(Succeed())
		return o.Status
	}
	allSlices := func() []kuberikcomv1alpha1.ReleaseSlice {
		var l kuberikcomv1alpha1.ReleaseSliceList
		Expect(k8sClient.List(ctx, &l, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})).To(Succeed())
		sort.Slice(l.Items, func(i, j int) bool { return l.Items[i].Name < l.Items[j].Name })
		return l.Items
	}
	sliceNames := func() []string {
		slices := allSlices()
		out := make([]string, 0, len(slices))
		for _, s := range slices {
			out = append(out, s.Name)
		}
		return out
	}
	tagsOf := func(ss ...kuberikcomv1alpha1.ReleaseSlice) map[string]kuberikcomv1alpha1.Release {
		m := map[string]kuberikcomv1alpha1.Release{}
		for _, s := range ss {
			for _, r := range s.Releases {
				m[r.Tag] = r
			}
		}
		return m
	}
	drainEvents := func() string {
		var all []string
		for len(rec.Events) > 0 {
			all = append(all, <-rec.Events)
		}
		return strings.Join(all, "\n")
	}

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("kind-%d", seq)
		feed = &feedSource{ident: "sha-of-url"}
		oci = newFake()
		rec = record.NewFakeRecorder(100)
		clock = baseTime.Add(time.Hour)
		core = &ReleaseSourceReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			MaxReleasesPerSlice: 5, MaxSliceBytes: 256 * 1024, MaxResolvesPerSync: 1000,
			Recorder: rec, Now: func() time.Time { return clock },
			SourceFactory: func(context.Context, client.Reader, *kuberikcomv1alpha1.ReleaseSource) (source.Source, error) {
				return oci, nil
			},
		}
		ociR = &OCIReleaseSourceReconciler{Core: core, SourceFactory: func(context.Context, client.Reader, kuberikcomv1alpha1.ReleaseSourceObject) (source.Source, error) {
			return oci, nil
		}}
		httpR = &HTTPReleaseSourceReconciler{Core: core, SourceFactory: func(context.Context, client.Reader, kuberikcomv1alpha1.ReleaseSourceObject) (source.Source, error) {
			return feed, nil
		}}
	})

	AfterEach(func() {
		for _, s := range allSlices() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &s))).To(Succeed())
		}
		meta := metav1.ObjectMeta{Name: name, Namespace: ns}
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &kuberikcomv1alpha1.ReleaseSource{ObjectMeta: meta}))).To(Succeed())
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &kuberikcomv1alpha1.OCIReleaseSource{ObjectMeta: meta}))).To(Succeed())
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &kuberikcomv1alpha1.HTTPReleaseSource{ObjectMeta: meta}))).To(Succeed())
	})

	It("an OCIReleaseSource writes <name>-o00000 slices labelled with its kind and the shared status", func() {
		createOCI(nil)
		oci.addN(0, 7)
		syncOCI()
		ss := allSlices()
		Expect(sliceNames()).To(Equal([]string{name + "-o00000", name + "-o00001"}))
		for _, s := range ss {
			Expect(s.Labels).To(HaveKeyWithValue(kuberikcomv1alpha1.ReleaseSourceLabel, name))
			Expect(s.Labels).To(HaveKeyWithValue(kuberikcomv1alpha1.ReleaseSourceKindLabel, "OCIReleaseSource"))
			Expect(s.OwnerReferences).To(HaveLen(1))
			Expect(s.OwnerReferences[0].Kind).To(Equal("OCIReleaseSource"))
			Expect(s.Annotations[IdentityAnnotation]).To(Equal("image:example.com/app"))
		}
		st := getOCI()
		Expect(st.Count).To(Equal(int32(7)))
		Expect(st.BackfillComplete).To(BeTrue())
		Expect(st.Newest.Tag).To(Equal(fakeTag(6)))
		Expect(st.OpenSlice).To(Equal(name + "-o00001"))
		Expect(meta.IsStatusConditionTrue(st.Conditions, kuberikcomv1alpha1.ReadyCondition)).To(BeTrue())
		Expect(meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.DeprecatedCondition)).To(BeNil())
	})

	It("an HTTPReleaseSource writes <name>-h00000 slices with the HTTP kind label", func() {
		createHTTP(nil)
		feed.set("1.30", "1.31", "1.32")
		syncHTTP()
		Expect(sliceNames()).To(Equal([]string{name + "-h00000"}))
		s := allSlices()[0]
		Expect(s.Labels).To(HaveKeyWithValue(kuberikcomv1alpha1.ReleaseSourceKindLabel, "HTTPReleaseSource"))
		Expect(s.OwnerReferences[0].Kind).To(Equal("HTTPReleaseSource"))
		Expect(s.Annotations[IdentityAnnotation]).To(Equal("url:sha-of-url"))
		st := getHTTP()
		Expect(st.Count).To(Equal(int32(3)))
		Expect(st.Newest.Tag).To(Equal("1.32"))
		Expect(st.Artifact).To(BeNil())
		Expect(meta.IsStatusConditionTrue(st.Conditions, kuberikcomv1alpha1.ReadyCondition)).To(BeTrue())
		// the CRD defaults the interval to 1h; the next sync is about an hour away
		h := &kuberikcomv1alpha1.HTTPReleaseSource{}
		Expect(k8sClient.Get(ctx, key(), h)).To(Succeed())
		Expect(h.Spec.Interval.Duration).To(Equal(time.Hour))
		Expect(h.Spec.Timeout.Duration).To(Equal(60 * time.Second))
	})

	It("RevisionMissing names the expression for an HTTPReleaseSource and the image for OCI", func() {
		createHTTP(nil)
		feed.set("1.30")
		syncHTTP()
		c := meta.FindStatusCondition(getHTTP().Conditions, kuberikcomv1alpha1.RevisionFoundCondition)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal("RevisionMissing"))
		Expect(c.Message).To(Equal("newest release 1.30 has no revision, so GitHub deployments and waves skip it; have the `releases` expression return a \"revision\" key"))
		Expect(drainEvents()).To(ContainSubstring("RevisionMissing"))

		createOCI(nil)
		tag := oci.add(0)
		oci.noRevision[tag] = true
		syncOCI()
		c = meta.FindStatusCondition(getOCI().Conditions, kuberikcomv1alpha1.RevisionFoundCondition)
		Expect(c.Message).To(ContainSubstring("org.opencontainers.image.revision"))
	})

	It("an empty listing completes the backfill (OCI and HTTP)", func() {
		createOCI(nil) // the fake has no tags
		syncOCI()
		st := getOCI()
		Expect(st.BackfillComplete).To(BeTrue())
		Expect(st.Count).To(BeZero())
		Expect(meta.IsStatusConditionTrue(st.Conditions, kuberikcomv1alpha1.ReadyCondition)).To(BeTrue())

		name += "-h"
		createHTTP(nil)
		feed.set()
		syncHTTP()
		st = getHTTP()
		Expect(st.BackfillComplete).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(st.Conditions, kuberikcomv1alpha1.ReadyCondition)).To(BeTrue())
		Expect(allSlices()).To(BeEmpty())
	})

	It("a ReleaseSource, an OCIReleaseSource and an HTTPReleaseSource of one name keep separate catalogues", func() {
		Expect(k8sClient.Create(ctx, &kuberikcomv1alpha1.ReleaseSource{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: kuberikcomv1alpha1.ReleaseSourceSpec{
				OCI:       &kuberikcomv1alpha1.OCISource{Image: "example.com/app", Policy: pol},
				Retention: kuberikcomv1alpha1.Retention{Days: ptr.To[int32](7), MinCount: ptr.To[int32](3)},
			},
		})).To(Succeed())
		createOCI(nil)
		createHTTP(nil)
		oci.addN(0, 4)
		feed.set("1.30", "1.31")
		syncOld()
		syncOCI()
		syncHTTP()
		Expect(sliceNames()).To(Equal([]string{name + "-00000", name + "-h00000", name + "-o00000"}))
		// every reconciler sees only its own slices: a second round changes nothing
		before := map[string]string{}
		for _, s := range allSlices() {
			before[s.Name] = s.ResourceVersion
		}
		clock = clock.Add(time.Minute)
		syncHTTP()
		syncOld()
		syncOCI()
		for _, s := range allSlices() {
			Expect(s.ResourceVersion).To(Equal(before[s.Name]), s.Name)
		}
		by := map[string]kuberikcomv1alpha1.ReleaseSlice{}
		for _, s := range allSlices() {
			by[s.Name] = s
		}
		Expect(by[name+"-00000"].Labels).NotTo(HaveKey(kuberikcomv1alpha1.ReleaseSourceKindLabel))
		Expect(by[name+"-00000"].OwnerReferences[0].Kind).To(Equal("ReleaseSource"))
		Expect(by[name+"-h00000"].Releases).To(HaveLen(2))
		Expect(by[name+"-o00000"].Releases).To(HaveLen(4))
		Expect(by[name+"-00000"].Releases).To(HaveLen(4))
		// the deprecated kind says so
		rs := &kuberikcomv1alpha1.ReleaseSource{}
		Expect(k8sClient.Get(ctx, key(), rs)).To(Succeed())
		c := meta.FindStatusCondition(rs.Status.Conditions, kuberikcomv1alpha1.DeprecatedCondition)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Message).To(ContainSubstring("OCIReleaseSource"))
	})

	It("refs that carry the full release do not count against the resolve budget", func() {
		core.MaxResolvesPerSync = 3
		core.MaxReleasesPerSlice = 100
		createHTTP(func(h *kuberikcomv1alpha1.HTTPReleaseSource) { h.Spec.Retention.MinCount = ptr.To[int32](100) })
		var tags []string
		for i := 0; i < 40; i++ {
			tags = append(tags, fmt.Sprintf("1.%03d", i))
		}
		feed.set(tags...)
		syncHTTP()
		st := getHTTP()
		Expect(st.Count).To(Equal(int32(40)))
		Expect(st.BackfillComplete).To(BeTrue())
		c := meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.SyncingCondition)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		for _, r := range tagsOf(allSlices()...) {
			Expect(r.FirstSeen.Time.Unix()).To(Equal(clock.Unix()))
		}
	})

	Describe("failures", func() {
		It("an expression that does not compile is ConfigInvalid and writes nothing", func() {
			createHTTP(nil)
			feed.set("1.30", "1.31")
			syncHTTP()
			before := allSlices()
			httpR.SourceFactory = func(context.Context, client.Reader, kuberikcomv1alpha1.ReleaseSourceObject) (source.Source, error) {
				return nil, errors.New("releases: ERROR: <input>:1:31: Syntax error: mismatched input '<EOF>'")
			}
			syncHTTP()
			st := getHTTP()
			ready := meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.ReadyCondition)
			Expect(ready.Status).To(Equal(metav1.ConditionFalse))
			Expect(ready.Reason).To(Equal("ConfigInvalid"))
			Expect(ready.Message).To(ContainSubstring("Syntax error"))
			Expect(allSlices()).To(HaveLen(len(before)))
			Expect(drainEvents()).To(ContainSubstring("ConfigInvalid"))
		})

		for _, reason := range []string{"ExpressionFailed", "ExpressionTooCostly", "InvalidReleases", "ResponseTooLarge"} {
			It(fmt.Sprintf("%s keeps serving the last catalogue (Stale, with the real reason) and ends in Ready=False", reason), func() {
				createHTTP(nil)
				feed.set("1.30", "1.31")
				syncHTTP()
				names := sliceNames()
				feed.err = source.Fail(reason, errors.New("the upstream detail"))
				clock = clock.Add(10 * time.Minute)
				syncHTTP()
				st := getHTTP()
				reach := meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.SourceReachableCondition)
				Expect(reach.Status).To(Equal(metav1.ConditionFalse))
				Expect(reach.Reason).To(Equal(reason))
				Expect(reach.Message).To(Equal("the upstream detail"))
				ready := meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.ReadyCondition)
				Expect(ready.Status).To(Equal(metav1.ConditionTrue))
				Expect(ready.Reason).To(Equal("Stale"))
				Expect(ready.Message).To(Equal(fmt.Sprintf("last sync failed (%s); serving the last catalogue", reason)))
				Expect(sliceNames()).To(Equal(names))
				Expect(st.Count).To(Equal(int32(2)))

				// 3 x interval (1h default) after the first failure Ready goes False
				clock = clock.Add(3*time.Hour + time.Minute)
				syncHTTP()
				ready = meta.FindStatusCondition(getHTTP().Conditions, kuberikcomv1alpha1.ReadyCondition)
				Expect(ready.Status).To(Equal(metav1.ConditionFalse))
				Expect(ready.Reason).To(Equal(reason))
				Expect(sliceNames()).To(Equal(names))

				// the feed recovers
				feed.err = nil
				syncHTTP()
				st = getHTTP()
				Expect(meta.IsStatusConditionTrue(st.Conditions, kuberikcomv1alpha1.ReadyCondition)).To(BeTrue())
				Expect(meta.IsStatusConditionTrue(st.Conditions, kuberikcomv1alpha1.SourceReachableCondition)).To(BeTrue())
			})
		}

		It("a plain network error keeps the existing Unreachable wording", func() {
			createHTTP(nil)
			feed.set("1.30")
			syncHTTP()
			feed.err = errors.New("connection refused")
			syncHTTP()
			st := getHTTP()
			Expect(meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.SourceReachableCondition).Reason).To(Equal("Unreachable"))
			ready := meta.FindStatusCondition(st.Conditions, kuberikcomv1alpha1.ReadyCondition)
			Expect(ready.Reason).To(Equal("Stale"))
			Expect(ready.Message).To(Equal("source unreachable; serving the last catalogue"))
		})

		It("a failure before the first catalogue is Ready=False with the real reason", func() {
			createHTTP(nil)
			feed.err = source.Fail("InvalidReleases", errors.New("duplicate tag 1.36 at index 1 and 4"))
			syncHTTP()
			ready := meta.FindStatusCondition(getHTTP().Conditions, kuberikcomv1alpha1.ReadyCondition)
			Expect(ready.Status).To(Equal(metav1.ConditionFalse))
			Expect(ready.Reason).To(Equal("InvalidReleases"))
			Expect(ready.Message).To(ContainSubstring("duplicate tag"))
			Expect(allSlices()).To(BeEmpty())
		})

		It("an edit that the feed rejects blocks the rebuild: old catalogue serves, Warning Event, Stale with the reason", func() {
			createHTTP(nil)
			feed.set("1.30", "1.31")
			feed.fp = "aaaa"
			syncHTTP()
			names := sliceNames()
			drainEvents()
			// the expression changed (fingerprint) and its evaluation fails
			feed.fp = "bbbb"
			feed.err = source.Fail("ExpressionFailed", errors.New("no such key: relaseDate"))
			syncHTTP()
			syncHTTP()
			Expect(sliceNames()).To(Equal(names))
			Expect(allSlices()[0].Annotations[IdentityAnnotation]).To(HaveSuffix("#aaaa"))
			ev := drainEvents()
			Expect(strings.Count(ev, "IdentityChangeBlocked")).To(Equal(1))
			Expect(ev).To(ContainSubstring("no such key: relaseDate"))
			ready := meta.FindStatusCondition(getHTTP().Conditions, kuberikcomv1alpha1.ReadyCondition)
			Expect(ready.Status).To(Equal(metav1.ConditionTrue))
			Expect(ready.Message).To(Equal("last sync failed (ExpressionFailed); serving the last catalogue"))
		})

		It("an empty result next to a non-empty catalogue raises ReleasesEmpty once", func() {
			createHTTP(nil)
			feed.set("1.30", "1.31")
			syncHTTP()
			drainEvents()
			feed.set()
			clock = clock.Add(time.Minute)
			syncHTTP()
			syncHTTP()
			Expect(strings.Count(drainEvents(), "ReleasesEmpty")).To(Equal(1))
			Expect(getHTTP().Count).To(Equal(int32(2))) // nothing removed
		})
	})

	Describe("firstSeen", func() {
		It("survives a rebuild after an expression edit; new tags start now", func() {
			createHTTP(nil)
			feed.set("1.30", "1.31", "1.32")
			feed.fp = "aaaa"
			t0 := clock
			syncHTTP()
			clock = clock.Add(48 * time.Hour)
			feed.set("1.30", "1.31", "1.32", "1.33")
			feed.fp = "bbbb" // the expression changed: a rebuild
			syncHTTP()
			Expect(drainEvents()).To(ContainSubstring("IdentityChanged"))
			rels := tagsOf(allSlices()...)
			Expect(rels).To(HaveLen(4))
			for _, tag := range []string{"1.30", "1.31", "1.32"} {
				Expect(rels[tag].FirstSeen.Time.Unix()).To(Equal(t0.Unix()), tag)
			}
			Expect(rels["1.33"].FirstSeen.Time.Unix()).To(Equal(clock.Unix()))
		})

		It("survives a rebuild that takes several reconciles (OCI resolve budget)", func() {
			core.MaxResolvesPerSync = 4
			createOCI(nil)
			oci.fp = "aaaa"
			oci.addN(0, 10)
			t0 := clock
			for i := 0; i < 6; i++ {
				syncOCI()
				clock = clock.Add(time.Second)
			}
			Expect(getOCI().Count).To(Equal(int32(10)))
			clock = baseTime.Add(100 * time.Hour)
			oci.fp = "bbbb"
			for i := 0; i < 8; i++ {
				syncOCI()
				clock = clock.Add(time.Second)
			}
			Expect(getOCI().Count).To(Equal(int32(10)))
			for tag, r := range tagsOf(allSlices()...) {
				Expect(r.FirstSeen.Time.Before(t0.Add(time.Minute))).To(BeTrue(), "%s firstSeen %v should be from the first build", tag, r.FirstSeen)
			}
		})

		It("an OCIReleaseSource's first build reads the same-named ReleaseSource's slices without touching them", func() {
			Expect(k8sClient.Create(ctx, &kuberikcomv1alpha1.ReleaseSource{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
				Spec: kuberikcomv1alpha1.ReleaseSourceSpec{
					OCI:       &kuberikcomv1alpha1.OCISource{Image: "example.com/app", Policy: pol},
					Retention: kuberikcomv1alpha1.Retention{Days: ptr.To[int32](7), MinCount: ptr.To[int32](3)},
				},
			})).To(Succeed())
			oci.addN(0, 4)
			t0 := clock
			syncOld()
			old := allSlices()
			Expect(old).To(HaveLen(1))
			oldRV := old[0].ResourceVersion

			clock = clock.Add(72 * time.Hour)
			oci.add(4) // published after the rename started: unknown to the old catalogue
			createOCI(nil)
			syncOCI()
			var neu []kuberikcomv1alpha1.ReleaseSlice
			for _, s := range allSlices() {
				if s.Labels[kuberikcomv1alpha1.ReleaseSourceKindLabel] == "OCIReleaseSource" {
					neu = append(neu, s)
				}
			}
			rels := tagsOf(neu...)
			Expect(rels).To(HaveLen(5))
			for i := 0; i < 4; i++ {
				Expect(rels[fakeTag(i)].FirstSeen.Time.Unix()).To(Equal(t0.Unix()), "carried from the ReleaseSource")
			}
			Expect(rels[fakeTag(4)].FirstSeen.Time.Unix()).To(Equal(clock.Unix()), "a tag the old catalogue did not hold starts now")
			// the old slices were only read
			for _, s := range allSlices() {
				if s.Name == name+"-00000" {
					Expect(s.ResourceVersion).To(Equal(oldRV))
				}
			}
		})

		It("a different identity gets no carry-over", func() {
			Expect(k8sClient.Create(ctx, &kuberikcomv1alpha1.ReleaseSource{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
				Spec: kuberikcomv1alpha1.ReleaseSourceSpec{
					OCI: &kuberikcomv1alpha1.OCISource{Image: "example.com/old-image", Policy: pol},
				},
			})).To(Succeed())
			oci.addN(0, 3)
			syncOld()
			clock = clock.Add(72 * time.Hour)
			createOCI(nil) // example.com/app
			syncOCI()
			for _, s := range allSlices() {
				if s.Labels[kuberikcomv1alpha1.ReleaseSourceKindLabel] == "OCIReleaseSource" {
					for _, r := range s.Releases {
						Expect(r.FirstSeen.Time.Unix()).To(Equal(clock.Unix()))
					}
				}
			}
		})
	})
})
