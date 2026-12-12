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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

// The Rollout watch starts when the Rollout CRD appears, not only at startup.
var _ = Describe("Rollout watch with a late CRD", func() {
	It("reads no Rollouts until the CRD is served, then watches them and protects the tag", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const ns = "default"
		const name = "late-crd"

		// no Rollout CRD at start
		crd := &unstructured.Unstructured{}
		crd.SetAPIVersion("apiextensions.k8s.io/v1")
		crd.SetKind("CustomResourceDefinition")
		crd.SetName("rollouts.kuberik.com")
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, crd))).To(Succeed())
		Eventually(func() bool {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(crd), crd.DeepCopy())
			return apierrors.IsNotFound(err)
		}, 60*time.Second, 200*time.Millisecond).Should(BeTrue())

		oldInterval := rolloutProbeInterval
		rolloutProbeInterval = 300 * time.Millisecond
		defer func() { rolloutProbeInterval = oldInterval }()

		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:     scheme.Scheme,
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Client:     client.Options{Cache: &client.CacheOptions{Unstructured: true}},
			Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		})
		Expect(err).NotTo(HaveOccurred())
		fake := newFake()
		fake.addN(0, 12) // created in Nov 2026: outside a 7 day window by the time of any run after that
		core := &ReleaseSourceReconciler{
			Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Scheme: mgr.GetScheme(),
			MaxReleasesPerSlice: 50, MaxSliceBytes: 256 * 1024, MaxResolvesPerSync: 1000,
			Recorder: record.NewFakeRecorder(100),
			Now:      func() time.Time { return baseTime.Add(60 * 24 * time.Hour) },
		}
		Expect((&OCIReleaseSourceReconciler{Core: core, SourceFactory: func(context.Context, client.Reader, kuberikcomv1alpha1.ReleaseSourceObject) (source.Source, error) {
			return fake, nil
		}}).SetupWithManager(mgr)).To(Succeed())
		go func() { defer GinkgoRecover(); Expect(mgr.Start(ctx)).To(Succeed()) }()

		Expect(k8sClient.Create(ctx, &kuberikcomv1alpha1.OCIReleaseSource{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: kuberikcomv1alpha1.OCIReleaseSourceSpec{
				Image: "example.com/app", Policy: &kuberikcomv1alpha1.OrderPolicy{Alphabetical: &kuberikcomv1alpha1.AlphabeticalPolicy{}},
				Retention: kuberikcomv1alpha1.Retention{Days: ptr.To[int32](7), MinCount: ptr.To[int32](1)},
			},
		})).To(Succeed())
		DeferCleanup(func() {
			var l kuberikcomv1alpha1.ReleaseSliceList
			_ = k8sClient.List(context.Background(), &l, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})
			for i := range l.Items {
				_ = k8sClient.Delete(context.Background(), &l.Items[i])
			}
			_ = k8sClient.Delete(context.Background(), &kuberikcomv1alpha1.OCIReleaseSource{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}})
		})
		tags := func() map[string]bool {
			var l kuberikcomv1alpha1.ReleaseSliceList
			Expect(k8sClient.List(ctx, &l, client.InNamespace(ns), client.MatchingLabels{kuberikcomv1alpha1.ReleaseSourceLabel: name})).To(Succeed())
			out := map[string]bool{}
			for _, s := range l.Items {
				for _, r := range s.Releases {
					out[r.Tag] = true
				}
			}
			return out
		}
		// the source syncs without Rollouts being readable
		Eventually(func() int { return len(tags()) }, 60*time.Second, 200*time.Millisecond).Should(Equal(1))
		Expect(core.rolloutsServed.Load()).To(BeFalse())

		// the CRD appears
		crd2 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
			"metadata": map[string]any{"name": "rollouts.kuberik.com"},
			"spec": map[string]any{
				"group": "kuberik.com", "scope": "Namespaced",
				"names": map[string]any{"kind": "Rollout", "listKind": "RolloutList", "plural": "rollouts", "singular": "rollout"},
				"versions": []any{map[string]any{"name": "v1alpha1", "served": true, "storage": true,
					"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "x-kubernetes-preserve-unknown-fields": true}}}},
			},
		}}
		Expect(k8sClient.Create(ctx, crd2)).To(Succeed())
		Eventually(core.rolloutsServed.Load, 60*time.Second, 200*time.Millisecond).Should(BeTrue())

		// a Rollout runs an old tag: the watch wakes the source, which cannot
		// admit it into a complete catalogue but must now protect/admit it
		var r *unstructured.Unstructured
		Eventually(func() error {
			r = rollout("app-late", ns, map[string]any{"name": name}, fakeTag(3))
			return k8sClient.Create(ctx, r)
		}, 30*time.Second, 200*time.Millisecond).Should(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), r) })
		Eventually(func() bool { return tags()[fakeTag(3)] }, 60*time.Second, 200*time.Millisecond).Should(BeTrue())
	})
})
