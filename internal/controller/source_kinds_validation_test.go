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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// CRD rules of the two new kinds, on a real API server. The HTTP rules are the
// ones proved in hack/spike-crd of the design branch.
var _ = Describe("CRD validation of OCIReleaseSource and HTTPReleaseSource", func() {
	ctx := context.Background()
	n := 0

	create := func(kind, spec string) (*unstructured.Unstructured, error) {
		var m map[string]any
		ExpectWithOffset(1, yaml.Unmarshal([]byte(spec), &m)).To(Succeed())
		n++
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(schema.GroupVersionKind{Group: "kuberik.com", Version: "v1alpha1", Kind: kind})
		u.SetNamespace("default")
		u.SetName(fmt.Sprintf("val-%s-%d", strings.ToLower(kind[:4]), n))
		u.Object["spec"] = m
		err := k8sClient.Create(ctx, u)
		if err == nil {
			DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, u)) })
		}
		return u, err
	}

	const httpOK = `url: https://feed.example.com/a
releases: body
policy: {semver: {range: ">=1.0.0"}}
`

	DescribeTable("HTTPReleaseSource",
		func(spec string, wantErr string) {
			_, err := create("HTTPReleaseSource", spec)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				return
			}
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(wantErr))
		},
		Entry("minimal https feed", httpOK, ""),
		Entry("interval 6h", httpOK+"interval: 6h\n", ""),
		Entry("interval 5m", httpOK+"interval: 5m\n", ""),
		Entry("interval below 5m", httpOK+"interval: 1m\n", "interval must be at least 5m"),
		Entry("http:// without insecure", "url: http://x.io/a\nreleases: body\npolicy: {semver: {range: '>=1'}}\n", "http:// needs insecure: true"),
		Entry("http:// with insecure", "url: http://x.io/a\ninsecure: true\nreleases: body\npolicy: {semver: {range: '>=1'}}\n", ""),
		Entry("user:password@", "url: https://u:p@x.io/a\nreleases: body\npolicy: {semver: {range: '>=1'}}\n", "without user:password@"),
		Entry("@ in the query is fine", "url: https://x.io/a?x=a@b\nreleases: body\npolicy: {semver: {range: '>=1'}}\n", ""),
		Entry("not a url", "url: not a url\nreleases: body\npolicy: {semver: {range: '>=1'}}\n", "url must be http(s)"),
		Entry("ftp", "url: ftp://x.io/a\nreleases: body\npolicy: {semver: {range: '>=1'}}\n", "url must be http(s)"),
		Entry("timeout 0s", httpOK+"timeout: 0s\n", "timeout must be above 0s"),
		Entry("timeout 10m", httpOK+"timeout: 10m\n", "at most 5m"),
		Entry("timeout 5m", httpOK+"timeout: 5m\n", ""),
		Entry("no policy", "url: https://x.io/a\nreleases: body\n", "policy"),
		Entry("two policies", "url: https://x.io/a\nreleases: body\npolicy: {semver: {range: '>=1'}, alphabetical: {}}\n", "must have at most 1"),
		Entry("empty releases", "url: https://x.io/a\nreleases: ''\npolicy: {semver: {range: '>=1'}}\n", "releases"),
		Entry("releases over 4096", "url: https://x.io/a\nreleases: "+strings.Repeat("a", 4097)+"\npolicy: {semver: {range: '>=1'}}\n", "Too long"),
		Entry("url over 2048", "url: https://x.io/"+strings.Repeat("a", 2048)+"\nreleases: body\npolicy: {semver: {range: '>=1'}}\n", "Too long"),
		Entry("no url", "releases: body\npolicy: {semver: {range: '>=1'}}\n", "url"),
	)

	It("refuses policy: {}", func() {
		_, err := create("HTTPReleaseSource", "url: https://x.io/a\nreleases: body\npolicy: {}\n")
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("policy"))
	})

	It("defaults interval to 1h, timeout to 60s and retention", func() {
		u, err := create("HTTPReleaseSource", httpOK)
		Expect(err).NotTo(HaveOccurred())
		spec := u.Object["spec"].(map[string]any)
		Expect(spec["interval"]).To(Equal("1h"))
		Expect(spec["timeout"]).To(Equal("60s"))
		Expect(spec["retention"]).To(Equal(map[string]any{"days": int64(7), "minCount": int64(30)}))
	})

	It("limits the name to 63 characters (the kuberik.com/release-source label value)", func() {
		long := func(kind, spec string, size int) error {
			var m map[string]any
			Expect(yaml.Unmarshal([]byte(spec), &m)).To(Succeed())
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(schema.GroupVersionKind{Group: "kuberik.com", Version: "v1alpha1", Kind: kind})
			u.SetNamespace("default")
			u.SetName(strings.Repeat("a", size))
			u.Object["spec"] = m
			err := k8sClient.Create(ctx, u)
			if err == nil {
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, u) })
			}
			return err
		}
		Expect(long("HTTPReleaseSource", httpOK, 63)).To(Succeed())
		err := long("HTTPReleaseSource", httpOK, 64)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("name must be at most 63 characters"))
		oci := "image: example.com/app\npolicy: {alphabetical: {}}\n"
		Expect(long("OCIReleaseSource", oci, 62)).To(Succeed())
		Expect(long("OCIReleaseSource", oci, 64)).NotTo(Succeed())
	})

	DescribeTable("OCIReleaseSource",
		func(spec string, wantErr string) {
			_, err := create("OCIReleaseSource", spec)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				return
			}
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(wantErr))
		},
		Entry("image with a policy", "image: example.com/app\npolicy: {semver: {range: '>=1.0.0'}}\n", ""),
		Entry("imagePolicyRef", "imagePolicyRef: {name: api}\n", ""),
		Entry("with secret, filter and interval", "image: example.com/app\nsecretRef: {name: ghcr}\nfilterTags: {pattern: '^v'}\npolicy: {alphabetical: {order: desc}}\ninterval: 10s\n", ""),
		Entry("neither image nor imagePolicyRef", "interval: 1m\n", "exactly one of image or imagePolicyRef"),
		Entry("both", "image: example.com/app\nimagePolicyRef: {name: api}\n", "exactly one of image or imagePolicyRef"),
		Entry("image without a policy", "image: example.com/app\n", "policy is required when image is set"),
		Entry("policy with imagePolicyRef", "imagePolicyRef: {name: api}\npolicy: {alphabetical: {}}\n", "must not be set with imagePolicyRef"),
		Entry("filterTags with imagePolicyRef", "imagePolicyRef: {name: api}\nfilterTags: {pattern: x}\n", "must not be set with imagePolicyRef"),
		Entry("interval below 10s", "image: example.com/app\npolicy: {alphabetical: {}}\ninterval: 5s\n", "interval must be at least 10s"),
		Entry("empty policy", "image: example.com/app\npolicy: {}\n", "policy"),
		Entry("aws with a ServiceAccount", "image: 1.dkr.ecr.eu-west-1.amazonaws.com/app\npolicy: {alphabetical: {}}\nprovider: aws\nserviceAccountName: app\n", ""),
		Entry("generic with a ServiceAccount", "image: example.com/app\npolicy: {alphabetical: {}}\nserviceAccountName: puller\n", ""),
		Entry("secretRef with a cloud provider", "image: example.com/app\npolicy: {alphabetical: {}}\nprovider: gcp\nsecretRef: {name: x}\n", "either secretRef"),
		Entry("unknown provider", "image: example.com/app\npolicy: {alphabetical: {}}\nprovider: oracle\n", "provider"),
		Entry("provider with imagePolicyRef", "imagePolicyRef: {name: api}\nprovider: aws\n", "come from the ImageRepository"),
		Entry("serviceAccountName with imagePolicyRef", "imagePolicyRef: {name: api}\nserviceAccountName: app\n", "come from the ImageRepository"),
	)

	It("OCIReleaseSource defaults interval to 1m", func() {
		u, err := create("OCIReleaseSource", "image: example.com/app\npolicy: {alphabetical: {}}\n")
		Expect(err).NotTo(HaveOccurred())
		Expect(u.Object["spec"].(map[string]any)["interval"]).To(Equal("1m"))
	})
})
