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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// OCIReleaseSourceSpec is the former ReleaseSource spec.oci lifted one level:
// same fields, same rules, same defaults.
// +kubebuilder:validation:XValidation:rule="has(self.image) != has(self.imagePolicyRef)",message="exactly one of image or imagePolicyRef must be set"
// +kubebuilder:validation:XValidation:rule="!has(self.image) || has(self.policy)",message="policy is required when image is set"
// +kubebuilder:validation:XValidation:rule="!has(self.imagePolicyRef) || (!has(self.policy) && !has(self.filterTags))",message="policy and filterTags come from the ImagePolicy and must not be set with imagePolicyRef"
// +kubebuilder:validation:XValidation:rule="!has(self.imagePolicyRef) || (!has(self.provider) && !has(self.serviceAccountName))",message="provider and serviceAccountName come from the ImageRepository and must not be set with imagePolicyRef"
// +kubebuilder:validation:XValidation:rule="!has(self.secretRef) || !has(self.provider) || self.provider == 'generic'",message="use either secretRef (static credentials) or a cloud provider, not both"
type OCIReleaseSourceSpec struct {
	// Image is the repository, e.g. ghcr.io/org/app.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Image string `json:"image,omitempty"`
	// SecretRef names a kubernetes.io/dockerconfigjson Secret.
	// +optional
	SecretRef *corev1.LocalObjectReference `json:"secretRef,omitempty"`
	// Provider selects how the controller logs in to the registry, as in a Flux
	// ImageRepository: generic (default) uses secretRef or the imagePullSecrets
	// of serviceAccountName; aws, azure or gcp get a short-lived registry token
	// through the cloud's workload identity only: of serviceAccountName when
	// set, else of the controller itself. A cloud provider cannot be combined
	// with secretRef.
	// +kubebuilder:validation:Enum=generic;aws;azure;gcp
	// +optional
	Provider string `json:"provider,omitempty"`
	// ServiceAccountName is a ServiceAccount in the source's namespace. With a
	// cloud provider the controller requests a token for it and exchanges it
	// for registry credentials of the cloud identity the ServiceAccount is
	// bound to (e.g. its eks.amazonaws.com/role-arn annotation on EKS); the
	// ServiceAccount runs no pods. With the generic provider its
	// imagePullSecrets are used, as in Flux.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
	// Insecure allows plain HTTP registries.
	// +optional
	Insecure bool `json:"insecure,omitempty"`
	// FilterTags has the Flux ImagePolicy shape.
	// +optional
	FilterTags *TagFilter `json:"filterTags,omitempty"`
	// Policy has the Flux ImagePolicy shape. Required with image: release
	// order and admission are defined by it (with imagePolicyRef the
	// ImagePolicy carries it).
	// +optional
	Policy *OrderPolicy `json:"policy,omitempty"`
	// ImagePolicyRef reads image, secretRef, provider, serviceAccountName,
	// filterTags and policy from an existing Flux ImagePolicy and its
	// ImageRepository (spec only); policy, filterTags, provider and
	// serviceAccountName must not be set with it.
	// +optional
	ImagePolicyRef *corev1.LocalObjectReference `json:"imagePolicyRef,omitempty"`

	// Interval between syncs. Jittered +-10% by the controller.
	// +kubebuilder:default="1m"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ms|s|m|h))+$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('10s')",message="interval must be at least 10s"
	// +optional
	Interval *metav1.Duration `json:"interval,omitempty"`

	// Suspend stops syncing while true.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// Retention controls when whole old slices are dropped.
	// +kubebuilder:default={}
	// +optional
	Retention Retention `json:"retention,omitempty"`
}

// OCISource is the OCI member of the deprecated ReleaseSource, built from the
// lifted fields.
func (s OCIReleaseSourceSpec) OCISource() *OCISource {
	return &OCISource{
		Image: s.Image, SecretRef: s.SecretRef, Insecure: s.Insecure,
		Provider: s.Provider, ServiceAccountName: s.ServiceAccountName,
		FilterTags: s.FilterTags, Policy: s.Policy, ImagePolicyRef: s.ImagePolicyRef,
	}
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ocirelsrc
// +kubebuilder:printcolumn:name="Newest",type=string,JSONPath=`.status.newest.tag`
// +kubebuilder:printcolumn:name="Count",type=integer,JSONPath=`.status.count`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 63",message="name must be at most 63 characters: it is the value of the kuberik.com/release-source label on every slice"

// OCIReleaseSource lists the tags of an OCI repository into a ReleaseSlice
// catalogue.
type OCIReleaseSource struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec OCIReleaseSourceSpec `json:"spec"`
	// +optional
	Status ReleaseSourceStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// OCIReleaseSourceList contains a list of OCIReleaseSource.
type OCIReleaseSourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OCIReleaseSource `json:"items"`
}

func init() {
	register(&OCIReleaseSource{}, &OCIReleaseSourceList{})
}
