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
	"fmt"
	"sort"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

// notModifiedSource answers a request that carries the cursor with a 304 (no
// listing), like the HTTP source does.
type notModifiedSource struct{ *fakeSource }

func (n notModifiedSource) Discover(ctx context.Context, cursor string) (source.DiscoverResult, error) {
	if cursor == "c1" {
		return source.DiscoverResult{NotModified: true, Cursor: cursor}, nil
	}
	res, err := n.fakeSource.Discover(ctx, cursor)
	res.Cursor, res.NotModified = "c1", false
	return res, err
}

// countingSource counts the full fetches (Discover without a cursor).
type countingSource struct {
	*fakeSource
	full int
}

func (c *countingSource) Discover(ctx context.Context, cursor string) (source.DiscoverResult, error) {
	if cursor == "c1" {
		return source.DiscoverResult{NotModified: true, Cursor: cursor}, nil
	}
	c.full++
	res, err := c.fakeSource.Discover(ctx, cursor)
	res.Cursor, res.NotModified = "c1", false
	return res, err
}

// busySource has no fetch slot.
type busySource struct{ *fakeSource }

func (busySource) Discover(context.Context, string) (source.DiscoverResult, error) {
	return source.DiscoverResult{}, source.ErrBusy
}

// forbiddenRollouts fails every list of Rollouts as an RBAC denial would.
type forbiddenRollouts struct{ client.Client }

func (f forbiddenRollouts) List(ctx context.Context, l client.ObjectList, opts ...client.ListOption) error {
	if u, ok := l.(*unstructured.UnstructuredList); ok && u.GetKind() == "RolloutList" {
		return errors.NewForbidden(schema.GroupResource{Group: "kuberik.com", Resource: "rollouts"}, "", fmt.Errorf("denied"))
	}
	return f.Client.List(ctx, l, opts...)
}

func rolloutHistory(name, ns string, ref map[string]any, tags ...string) *unstructured.Unstructured {
	u := rollout(name, ns, ref, "")
	hist := make([]any, 0, len(tags))
	for _, t := range tags {
		hist = append(hist, map[string]any{"version": map[string]any{"tag": t}})
	}
	u.Object["status"] = map[string]any{"history": hist}
	return u
}

func rollout(name, ns string, ref map[string]any, tag string) *unstructured.Unstructured {
	u := newRolloutObject()
	u.SetName(name)
	u.SetNamespace(ns)
	spec := map[string]any{}
	if ref != nil {
		spec["releaseSourceRef"] = ref
	}
	u.Object["spec"] = spec
	if tag != "" {
		u.Object["status"] = map[string]any{"history": []any{
			map[string]any{"version": map[string]any{"tag": tag}},
			map[string]any{"version": map[string]any{"tag": "older"}},
		}}
	}
	return u
}

var _ = Describe("Tags that Rollouts run", func() {
	const ns = "default"
	var (
		ctx   = context.Background()
		clock time.Time
		core  *ReleaseSourceReconciler
		ociR  *OCIReleaseSourceReconciler
		fake  *fakeSource
		src   source.Source
		name  string
		seq   int
		pol   = &kuberikcomv1alpha1.OrderPolicy{Alphabetical: &kuberikcomv1alpha1.AlphabeticalPolicy{}}
	)

	BeforeEach(func() {
		crd := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
			"metadata": map[string]any{"name": "rollouts.kuberik.com"},
			"spec": map[string]any{
				"group": "kuberik.com", "scope": "Namespaced",
				"names": map[string]any{"kind": "Rollout", "listKind": "RolloutList", "plural": "rollouts", "singular": "rollout"},
				"versions": []any{map[string]any{"name": "v1alpha1", "served": true, "storage": true,
					"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "x-kubernetes-preserve-unknown-fields": true}}}},
			},
		}}
		if err := k8sClient.Create(ctx, crd); err != nil {
			Expect(errors.IsAlreadyExists(err)).To(BeTrue(), err.Error())
		}
		Eventually(func() error { // the CRD is served once established
			l := &unstructured.UnstructuredList{}
			l.SetGroupVersionKind(rolloutGVK.GroupVersion().WithKind("RolloutList"))
			return k8sClient.List(ctx, l, client.InNamespace(ns))
		}, 30*time.Second, 200*time.Millisecond).Should(Succeed())
		seq++
		name = fmt.Sprintf("dep-%d", seq)
		fake = newFake()
		src = fake
		clock = baseTime.Add(30 * 24 * time.Hour)
		core = &ReleaseSourceReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			MaxReleasesPerSlice: 2, MaxSliceBytes: 256 * 1024, MaxResolvesPerSync: 1000,
			Recorder: record.NewFakeRecorder(100), Now: func() time.Time { return clock },
		}
		ociR = &OCIReleaseSourceReconciler{Core: core, SourceFactory: func(context.Context, client.Reader, kuberikcomv1alpha1.ReleaseSourceObject) (source.Source, error) {
			return src, nil
		}}
	})
	AfterEach(func() {
		var l kuberikcomv1alpha1.ReleaseSliceList
		Expect(k8sClient.List(ctx, &l, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})).To(Succeed())
		for i := range l.Items {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &l.Items[i]))).To(Succeed())
		}
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &kuberikcomv1alpha1.OCIReleaseSource{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}))).To(Succeed())
		Expect(k8sClient.DeleteAllOf(ctx, newRolloutObject(), client.InNamespace(ns))).To(Succeed())
	})

	create := func() {
		Expect(k8sClient.Create(ctx, &kuberikcomv1alpha1.OCIReleaseSource{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: kuberikcomv1alpha1.OCIReleaseSourceSpec{
				Image: "example.com/app", Policy: pol,
				Retention: kuberikcomv1alpha1.Retention{Days: ptr.To[int32](7), MinCount: ptr.To[int32](1)},
			},
		})).To(Succeed())
	}
	sync := func() {
		_, err := ociR.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: ns}})
		Expect(err).NotTo(HaveOccurred())
	}
	catalogueTags := func() []string {
		var l kuberikcomv1alpha1.ReleaseSliceList
		Expect(k8sClient.List(ctx, &l, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})).To(Succeed())
		var out []string
		for _, s := range l.Items {
			for _, r := range s.Releases {
				out = append(out, r.Tag)
			}
		}
		sort.Strings(out)
		return out
	}
	runs := func(ref map[string]any, tag string) {
		Expect(k8sClient.Create(ctx, rollout("app-"+name, ns, ref, tag))).To(Succeed())
	}

	It("a new source admits the tag a Rollout runs although it is outside retention", func() {
		create()
		fake.addN(0, 12)                               // every tag is 30 days old, retention is 7 days with minCount 1
		runs(map[string]any{"name": name}, fakeTag(3)) // no kind: OCIReleaseSource
		sync()
		tags := catalogueTags()
		Expect(tags).To(ContainElement(fakeTag(3)))
		Expect(tags).To(ContainElement(fakeTag(11)))
		Expect(tags).NotTo(ContainElement(fakeTag(2)), "only the deployed tag is added below the window")
		Expect(tags).To(HaveLen(2))
		Expect(getOCIStatus(ctx, name).BackfillComplete).To(BeTrue())
	})

	It("ignores Rollouts of another source, kind or namespace-less refs", func() {
		create()
		fake.addN(0, 12)
		runs(map[string]any{"name": name, "kind": "HTTPReleaseSource"}, fakeTag(3))
		Expect(k8sClient.Create(ctx, rollout("other-"+name, ns, map[string]any{"name": "someone-else"}, fakeTag(4)))).To(Succeed())
		Expect(k8sClient.Create(ctx, rollout("none-"+name, ns, nil, fakeTag(5)))).To(Succeed())
		sync()
		Expect(catalogueTags()).To(Equal([]string{fakeTag(11)}))
	})

	It("an explicit kind OCIReleaseSource counts", func() {
		create()
		fake.addN(0, 12)
		runs(map[string]any{"name": name, "kind": "OCIReleaseSource"}, fakeTag(6))
		sync()
		Expect(catalogueTags()).To(ContainElement(fakeTag(6)))
	})

	It("a tag deployed later than the build is admitted when the feed answers 304", func() {
		create()
		nm := notModifiedSource{fake}
		src = nm
		fake.addN(0, 12)
		sync() // cursor c1 stored, backfill complete, only the newest is inside the window
		Expect(catalogueTags()).To(HaveLen(1))
		clock = clock.Add(time.Minute)
		sync() // 304: nothing to do
		Expect(catalogueTags()).To(HaveLen(1))
		runs(map[string]any{"name": name}, fakeTag(4)) // pinned to an old release
		clock = clock.Add(time.Minute)
		sync()
		Expect(catalogueTags()).To(ContainElement(fakeTag(4)))
		Expect(catalogueTags()).To(HaveLen(2))
	})

	It("a deployed tag the feed never lists does not defeat 304s", func() {
		create()
		cs := &countingSource{fakeSource: fake}
		src = cs
		fake.addN(0, 12)
		sync()
		Expect(cs.full).To(Equal(1))
		runs(map[string]any{"name": name}, "ghost-tag") // in no listing
		for i := 0; i < 4; i++ {
			clock = clock.Add(time.Minute)
			sync()
		}
		Expect(cs.full).To(Equal(2), "one extra full fetch for the new set of missing tags, then conditional requests again")
		// a different missing tag is a new set: one more
		Expect(k8sClient.DeleteAllOf(ctx, newRolloutObject(), client.InNamespace(ns))).To(Succeed())
		runs(map[string]any{"name": name}, "another-ghost")
		for i := 0; i < 3; i++ {
			clock = clock.Add(time.Minute)
			sync()
		}
		Expect(cs.full).To(Equal(3))
	})

	It("a busy source requeues shortly and writes nothing", func() {
		create()
		src = busySource{fake}
		res, err := ociR.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: ns}})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">=", 4*time.Second))
		Expect(res.RequeueAfter).To(BeNumerically("<=", 7*time.Second))
		st := getOCIStatus(ctx, name)
		Expect(st.Conditions).To(BeEmpty())
		Expect(catalogueTags()).To(BeEmpty())
	})

	It("the rollback target (history[1]) is admitted and protected too", func() {
		clock = baseTime.Add(time.Hour)
		create()
		fake.addN(0, 6) // slices of 2: [5,4] [3,2] [1,0]
		sync()
		clock = baseTime.Add(30 * 24 * time.Hour)
		fake.add(6)
		Expect(k8sClient.Create(ctx, rolloutHistory("app-"+name, ns, map[string]any{"name": name}, fakeTag(5), fakeTag(0)))).To(Succeed())
		sync()
		Expect(catalogueTags()).To(ContainElement(fakeTag(0)), "history[1] holds its slice")

		// and a rebuild admits it although it is outside the window
		fake.fp = "new" // identity change: rebuild
		sync()
		Expect(catalogueTags()).To(ContainElements(fakeTag(0), fakeTag(5), fakeTag(6)))
	})

	Describe("reading Rollouts", func() {
		It("a Forbidden list protects nothing, warns once and the source keeps syncing", func() {
			rec := record.NewFakeRecorder(50)
			core.Recorder = rec
			core.Client = forbiddenRollouts{k8sClient}
			create()
			fake.addN(0, 6)
			sync()
			sync()
			Expect(catalogueTags()).NotTo(BeEmpty())
			st := getOCIStatus(ctx, name)
			Expect(st.Count).To(BeNumerically(">", 0))
			var events []string
			for len(rec.Events) > 0 {
				events = append(events, <-rec.Events)
			}
			n := 0
			for _, e := range events {
				if strings.Contains(e, "RolloutsUnreadable") {
					n++
				}
			}
			Expect(n).To(Equal(1))
		})

		It("a manager-wired controller reads no Rollouts until the watch is up", func() {
			create()
			fake.addN(0, 12)
			runs(map[string]any{"name": name}, fakeTag(3))
			core.rolloutsGated = true // not served yet
			sync()
			Expect(catalogueTags()).NotTo(ContainElement(fakeTag(3)))
			core.rolloutsServed.Store(true)
			fake.fp = "x" // rebuild
			sync()
			Expect(catalogueTags()).To(ContainElement(fakeTag(3)))
		})
	})

	Describe("retention", func() {
		build := func() {
			clock = baseTime.Add(time.Hour)
			create()
			fake.addN(0, 6) // slices of 2: [5,4] [3,2] [1,0]
			sync()
			Expect(catalogueTags()).To(HaveLen(6))
			clock = baseTime.Add(30 * 24 * time.Hour) // everything is expired now
			fake.add(6)                               // a new open slice; the old ones are all sealed
		}
		It("drops the expired old slices when no Rollout runs them", func() {
			build()
			sync()
			Expect(catalogueTags()).NotTo(ContainElement(fakeTag(0)))
		})
		It("never drops a slice holding a tag a Rollout runs", func() {
			build()
			runs(map[string]any{"name": name}, fakeTag(0))
			sync()
			Expect(catalogueTags()).To(ContainElement(fakeTag(0)))
		})
	})

	Describe("watch mapping", func() {
		It("maps a Rollout to the source of the controller's kind, defaulting the kind", func() {
			m := rolloutRequests(kuberikcomv1alpha1.KindOCIReleaseSource)
			Expect(m(ctx, rollout("a", ns, map[string]any{"name": "api"}, ""))).To(Equal([]reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: ns, Name: "api"}}}))
			Expect(m(ctx, rollout("a", ns, map[string]any{"name": "api", "kind": "HTTPReleaseSource"}, ""))).To(BeEmpty())
			Expect(m(ctx, rollout("a", ns, nil, ""))).To(BeEmpty())
			h := rolloutRequests(kuberikcomv1alpha1.KindHTTPReleaseSource)
			Expect(h(ctx, rollout("a", ns, map[string]any{"name": "eks", "kind": "HTTPReleaseSource"}, ""))).To(HaveLen(1))
		})
		It("lets only a changed source reference or deployed tag through", func() {
			p := rolloutPredicate()
			ref := map[string]any{"name": "api"}
			Expect(p.Create(event.CreateEvent{Object: rollout("a", ns, ref, "t1")})).To(BeTrue())
			Expect(p.Update(event.UpdateEvent{ObjectOld: rollout("a", ns, ref, "t1"), ObjectNew: rollout("a", ns, ref, "t1")})).To(BeFalse())
			Expect(p.Update(event.UpdateEvent{ObjectOld: rollout("a", ns, ref, "t1"), ObjectNew: rollout("a", ns, ref, "t2")})).To(BeTrue())
			Expect(p.Update(event.UpdateEvent{ObjectOld: rollout("a", ns, ref, "t1"), ObjectNew: rollout("a", ns, map[string]any{"name": "other"}, "t1")})).To(BeTrue())
			Expect(p.Delete(event.DeleteEvent{Object: rollout("a", ns, ref, "t1")})).To(BeFalse())
		})
	})
})

func getOCIStatus(ctx context.Context, name string) kuberikcomv1alpha1.ReleaseSourceStatus {
	o := &kuberikcomv1alpha1.OCIReleaseSource{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, o)).To(Succeed())
	return o.Status
}
