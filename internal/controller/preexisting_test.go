package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/slicer"
	"github.com/kuberik/release-controller/internal/source"
)

var _ = Describe("preexisting and the rebuild carry-over", func() {
	const ns = "default"
	ctx := context.Background()
	n := 0
	var (
		fake  *fakeSource
		clock time.Time
		r     *ReleaseSourceReconciler
		name  string
		key   types.NamespacedName
	)

	BeforeEach(func() {
		n++
		name = fmt.Sprintf("pre-%d", n)
		key = types.NamespacedName{Name: name, Namespace: ns}
		fake = newFake()
		clock = baseTime.Add(time.Hour)
		r = &ReleaseSourceReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			MaxReleasesPerSlice: 7, MaxSliceBytes: 256 * 1024, MaxResolvesPerSync: 4,
			Recorder: record.NewFakeRecorder(10000),
			Now:      func() time.Time { return clock },
			SourceFactory: func(context.Context, client.Reader, *kuberikcomv1alpha1.ReleaseSource) (source.Source, error) {
				return fake, nil
			},
		}
		rs := &kuberikcomv1alpha1.ReleaseSource{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: kuberikcomv1alpha1.ReleaseSourceSpec{
				OCI:       &kuberikcomv1alpha1.OCISource{Image: "example.com/app", Policy: &kuberikcomv1alpha1.OrderPolicy{Alphabetical: &kuberikcomv1alpha1.AlphabeticalPolicy{}}},
				Retention: kuberikcomv1alpha1.Retention{Days: ptr.To[int32](0), MinCount: ptr.To[int32](3)},
			},
		}
		Expect(k8sClient.Create(ctx, rs)).To(Succeed())
	})
	AfterEach(func() {
		_ = k8sClient.DeleteAllOf(ctx, &kuberikcomv1alpha1.ReleaseSlice{}, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})
		_ = k8sClient.Delete(ctx, &kuberikcomv1alpha1.ReleaseSource{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}})
		_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name + carryOverSuffix, Namespace: ns}})
	})

	sync := func() {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		clock = clock.Add(time.Hour) // distinct firstSeen per sync
	}
	getRS := func() *kuberikcomv1alpha1.ReleaseSource {
		rs := &kuberikcomv1alpha1.ReleaseSource{}
		Expect(k8sClient.Get(ctx, key, rs)).To(Succeed())
		return rs
	}
	catalogue := func() map[string]kuberikcomv1alpha1.Release {
		var l kuberikcomv1alpha1.ReleaseSliceList
		Expect(k8sClient.List(ctx, &l, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})).To(Succeed())
		out := map[string]kuberikcomv1alpha1.Release{}
		for _, rel := range slicer.Merge(l.Items) {
			out[rel.Tag] = rel
		}
		return out
	}
	complete := func() {
		for i := 0; i < 40 && !getRS().Status.BackfillComplete; i++ {
			sync()
		}
		Expect(getRS().Status.BackfillComplete).To(BeTrue())
	}
	carryExists := func() bool {
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + carryOverSuffix, Namespace: ns}, &corev1.ConfigMap{})
		return err == nil
	}
	setFP := func(fp string) { fake.fp = fp }

	It("the initial build marks the starting release and the backfill, a later release is not", func() {
		fake.addN(1, 13)
		complete()
		Expect(getRS().Status.InitialBuildDone).To(BeTrue())
		for tag, rel := range catalogue() {
			Expect(rel.Preexisting).To(BeTrue(), tag)
		}
		late := fake.add(13)
		sync()
		cat := catalogue()
		Expect(cat).To(HaveLen(13))
		Expect(cat[late].Preexisting).To(BeFalse())
		Expect(getRS().Status.InitialBuildDone).To(BeTrue())
	})

	It("an empty repository at start: the first tags, admitted later, are not preexisting", func() {
		sync() // empty listing
		sync()
		Expect(getRS().Status.InitialBuildDone).To(BeFalse())
		fake.addN(1, 4)
		complete()
		Expect(getRS().Status.InitialBuildDone).To(BeTrue())
		Expect(catalogue()).To(HaveLen(3))
		for tag, rel := range catalogue() {
			Expect(rel.Preexisting).To(BeFalse(), tag)
		}
	})

	It("an identity rebuild carries firstSeen and preexisting over; tags it newly includes get false and now", func() {
		fake.addN(1, 13)
		complete()
		fake.add(13)
		sync()
		before := catalogue()
		Expect(before).To(HaveLen(13))
		Expect(carryExists()).To(BeFalse())
		// A backdated tag that the old catalogue did not hold (filtered out until now).
		hidden := fake.add(0)
		fake.created[hidden] = baseTime.Add(-24 * time.Hour)
		fake.tags = fake.tags[:len(fake.tags)-1]
		fake.tags = append(fake.tags, hidden)
		setFP("v2")
		sync()
		Expect(carryExists()).To(BeTrue()) // rebuild in progress: 4 resolves per sync
		complete()
		Expect(carryExists()).To(BeFalse())
		after := catalogue()
		Expect(after).To(HaveLen(14))
		for tag, old := range before {
			Expect(after[tag].Preexisting).To(Equal(old.Preexisting), tag)
			Expect(after[tag].FirstSeen.Time.Equal(old.FirstSeen.Time)).To(BeTrue(), tag)
		}
		Expect(after[hidden].Preexisting).To(BeFalse())
		Expect(after[hidden].FirstSeen.Time.After(before[fakeTag(13)].FirstSeen.Time)).To(BeTrue())
	})

	It("a foreign ConfigMap under the carry-over name fails the rebuild instead of looping", func() {
		fake.addN(1, 6)
		complete()
		foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name + carryOverSuffix, Namespace: ns}}
		Expect(k8sClient.Create(ctx, foreign)).To(Succeed())
		setFP("v2")
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).To(MatchError(ContainSubstring("is not owned by ReleaseSource")))
	})

	It("a second identity change mid-rebuild merges into the carry-over", func() {
		fake.addN(1, 21)
		complete()
		before := catalogue()
		setFP("v2")
		sync()
		sync() // part of the new catalogue is built
		Expect(carryExists()).To(BeTrue())
		setFP("v3")
		sync()
		setFP("v4")
		sync()
		Expect(carryExists()).To(BeTrue())
		complete()
		Expect(carryExists()).To(BeFalse())
		after := catalogue()
		Expect(after).To(HaveLen(20))
		for tag, old := range before {
			Expect(after[tag].Preexisting).To(BeTrue(), tag)
			Expect(after[tag].FirstSeen.Time.Equal(old.FirstSeen.Time)).To(BeTrue(), tag)
		}
	})

	It("a rebuild before the initial build finished still carries values and sets initialBuildDone at the end", func() {
		fake.addN(1, 21)
		sync() // partial initial build
		Expect(getRS().Status.BackfillComplete).To(BeFalse())
		setFP("v2")
		complete()
		Expect(getRS().Status.InitialBuildDone).To(BeTrue())
		pre, plain := 0, 0
		for _, rel := range catalogue() {
			if rel.Preexisting {
				pre++
			} else {
				plain++
			}
		}
		Expect(pre).To(Equal(4)) // only what the first sync admitted was carried as preexisting
		Expect(plain).To(Equal(16))
	})

	It("slices deleted by hand after initialBuildDone do not grant preexisting", func() {
		fake.addN(1, 13)
		complete()
		Expect(k8sClient.DeleteAllOf(ctx, &kuberikcomv1alpha1.ReleaseSlice{}, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})).To(Succeed())
		sync() // resets the stored progress, then rebuilds over several syncs
		complete()
		Expect(getRS().Status.InitialBuildDone).To(BeTrue())
		Expect(catalogue()).To(HaveLen(12))
		for tag, rel := range catalogue() {
			Expect(rel.Preexisting).To(BeFalse(), tag)
		}
	})
})
