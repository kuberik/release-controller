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

// HTTPReleaseSourceSpec fetches one JSON document and turns it into releases
// with one CEL expression.
// +kubebuilder:validation:XValidation:rule="self.url.startsWith('https://') || self.?insecure.orValue(false)",message="http:// needs insecure: true"
type HTTPReleaseSourceSpec struct {
	// URL of a JSON document. https:// unless insecure is true.
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule="isURL(self) && url(self).getScheme() in ['https', 'http'] && !self.matches('^[a-z]+://[^/?#]*@')",message="url must be http(s) without user:password@"
	URL string `json:"url"`

	// SecretRef: keys username+password (basic) or bearerToken.
	// +optional
	SecretRef *corev1.LocalObjectReference `json:"secretRef,omitempty"`
	// CertSecretRef: keys ca.crt, and tls.crt+tls.key for mTLS (Flux shape).
	// +optional
	CertSecretRef *corev1.LocalObjectReference `json:"certSecretRef,omitempty"`
	// Insecure allows http:// URLs. TLS verification is never skipped.
	// +optional
	Insecure bool `json:"insecure,omitempty"`
	// Timeout of one fetch.
	// +kubebuilder:default="60s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ms|s|m))+$`
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s') && duration(self) <= duration('5m')",message="timeout must be above 0s and at most 5m"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Releases is a CEL expression over `body` (the decoded JSON) that returns
	// a list of objects with keys tag (required), version, created, url,
	// revision, requires, rollbackBarrier, metadata.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	Releases string `json:"releases"`

	// Policy orders releases by version (by tag when no release has one).
	// +required
	Policy *OrderPolicy `json:"policy"`

	// Interval between fetches. Jittered +-10% by the controller.
	// +kubebuilder:default="1h"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ms|s|m|h))+$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('5m')",message="interval must be at least 5m"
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

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=httprelsrc
// +kubebuilder:printcolumn:name="Newest",type=string,JSONPath=`.status.newest.tag`
// +kubebuilder:printcolumn:name="Count",type=integer,JSONPath=`.status.count`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 63",message="name must be at most 63 characters: it is the value of the kuberik.com/release-source label on every slice"

// HTTPReleaseSource builds a release catalogue from a JSON document.
type HTTPReleaseSource struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec HTTPReleaseSourceSpec `json:"spec"`
	// Status is the shared ReleaseSourceStatus (artifact stays empty).
	// +optional
	Status ReleaseSourceStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// HTTPReleaseSourceList contains a list of HTTPReleaseSource.
type HTTPReleaseSourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []HTTPReleaseSource `json:"items"`
}

func init() {
	register(&HTTPReleaseSource{}, &HTTPReleaseSourceList{})
}
