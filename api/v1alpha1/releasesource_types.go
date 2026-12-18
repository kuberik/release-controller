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

const (
	// ReleaseSourceLabel is set on every ReleaseSlice and holds the name of
	// the owning ReleaseSource.
	ReleaseSourceLabel = "kuberik.com/release-source"

	// ReadyCondition: the catalogue is usable by readers.
	ReadyCondition = "Ready"
	// SourceReachableCondition: the upstream (registry) answered the last sync.
	SourceReachableCondition = "SourceReachable"
	// SyncingCondition: the resolve budget was not yet drained.
	SyncingCondition = "Syncing"
	// RevisionFoundCondition: the newest release carries a revision (commit
	// SHA). False (reason RevisionMissing) means GitHub deployments and waves
	// skip it.
	RevisionFoundCondition = "RevisionFound"
)

// ReleaseSourceSpec is the deprecated union: only oci. New sources use
// OCIReleaseSource or HTTPReleaseSource.
type ReleaseSourceSpec struct {
	// OCI lists tags of an OCI repository.
	// +optional
	OCI *OCISource `json:"oci,omitempty"`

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

// Retention mirrors Rollout.availableReleasesRetentionDays / MinCount.
type Retention struct {
	// Days after which a release counts as expired. 0 means age never expires anything.
	// +kubebuilder:default=7
	// +kubebuilder:validation:Minimum=0
	// +optional
	Days *int32 `json:"days,omitempty"`
	// MinCount is the number of newest releases always kept.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	// +optional
	MinCount *int32 `json:"minCount,omitempty"`
}

// OCISource configures an OCI repository source.
// +kubebuilder:validation:XValidation:rule="has(self.image) != has(self.imagePolicyRef)",message="exactly one of image or imagePolicyRef must be set"
// +kubebuilder:validation:XValidation:rule="!has(self.image) || has(self.policy)",message="policy is required when image is set"
// +kubebuilder:validation:XValidation:rule="!has(self.imagePolicyRef) || (!has(self.policy) && !has(self.filterTags))",message="policy and filterTags come from the ImagePolicy and must not be set with imagePolicyRef"
// +kubebuilder:validation:XValidation:rule="!has(self.imagePolicyRef) || (!has(self.provider) && !has(self.serviceAccountName))",message="provider and serviceAccountName come from the ImageRepository and must not be set with imagePolicyRef"
// +kubebuilder:validation:XValidation:rule="!has(self.secretRef) || !has(self.provider) || self.provider == 'generic'",message="use either secretRef (static credentials) or a cloud provider, not both"
type OCISource struct {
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
	// ServiceAccountName is a ServiceAccount in the ReleaseSource's namespace.
	// With a cloud provider the controller requests a token for it and
	// exchanges it for registry credentials of the cloud identity the
	// ServiceAccount is bound to (e.g. its eks.amazonaws.com/role-arn
	// annotation on EKS); the ServiceAccount runs no pods. With the generic
	// provider its imagePullSecrets are used, as in Flux.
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
}

// TagFilter filters tags by regular expression (Flux ImagePolicy shape).
type TagFilter struct {
	// Pattern is a regular expression tags must match.
	// +optional
	Pattern string `json:"pattern,omitempty"`
	// Extract is a capture-group expression applied before ordering.
	// +optional
	Extract string `json:"extract,omitempty"`
}

// OrderPolicy picks how tags are ordered (Flux ImagePolicy shape). Exactly one member.
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:MaxProperties=1
type OrderPolicy struct {
	// +optional
	SemVer *SemVerPolicy `json:"semver,omitempty"`
	// +optional
	Alphabetical *AlphabeticalPolicy `json:"alphabetical,omitempty"`
	// +optional
	Numerical *NumericalPolicy `json:"numerical,omitempty"`
}

// SemVerPolicy orders tags by semantic version within a range.
type SemVerPolicy struct {
	// +kubebuilder:validation:MinLength=1
	Range string `json:"range"`
}

// AlphabeticalPolicy orders tags alphabetically.
type AlphabeticalPolicy struct {
	// +kubebuilder:default=asc
	// +kubebuilder:validation:Enum=asc;desc
	// +optional
	Order string `json:"order,omitempty"`
}

// NumericalPolicy orders tags numerically.
type NumericalPolicy struct {
	// +kubebuilder:default=asc
	// +kubebuilder:validation:Enum=asc;desc
	// +optional
	Order string `json:"order,omitempty"`
}

// ReleaseRef identifies the newest release.
type ReleaseRef struct {
	Tag string `json:"tag"`
	// +optional
	Created *metav1.Time `json:"created,omitempty"`
	// +kubebuilder:validation:MaxLength=128
	// +optional
	Revision string `json:"revision,omitempty"`
}

// ArtifactMetadata is the artifact-level metadata of the newest release.
type ArtifactMetadata struct {
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Type string `json:"type,omitempty"`
	// +kubebuilder:validation:MaxLength=512
	// +optional
	SourceURL string `json:"sourceURL,omitempty"`
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Title string `json:"title,omitempty"`
	// +kubebuilder:validation:MaxLength=2048
	// +optional
	Description string `json:"description,omitempty"`
}

// ReleaseSourceStatus defines the observed state of ReleaseSource.
type ReleaseSourceStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Newest is the newest release in the catalogue.
	// +optional
	Newest *ReleaseRef `json:"newest,omitempty"`
	// Count of releases in the catalogue.
	// +optional
	Count int32 `json:"count,omitempty"`
	// SliceCount is the number of ReleaseSlices of this source. Slice names
	// are not listed (an unbounded catalogue would overflow any list bound);
	// readers select slices by the kuberik.com/release-source label.
	// +optional
	SliceCount int32 `json:"sliceCount,omitempty"`
	// OpenSlice is the name of the slice taking new releases ("" if none).
	// +optional
	OpenSlice string `json:"openSlice,omitempty"`
	// BackfillComplete is true once the catalogue reaches back to the
	// retention window (or the registry has no older tags). While false the
	// controller keeps walking older tags in policy-descending order.
	// +optional
	BackfillComplete bool `json:"backfillComplete,omitempty"`
	// +optional
	NextSliceIndex int32 `json:"nextSliceIndex,omitempty"`
	// Artifact metadata of the newest release.
	// +optional
	Artifact *ArtifactMetadata `json:"artifact,omitempty"`
	// Cursor is source-opaque (e.g. an ETag).
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Cursor string `json:"cursor,omitempty"`
	// +optional
	LastSyncTime *metav1.Time `json:"lastSyncTime,omitempty"`
	// Conditions: Ready, SourceReachable, Syncing, RevisionFound, and Deprecated
	// on the deprecated ReleaseSource kind.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=relsrc
// +kubebuilder:printcolumn:name="Newest",type=string,JSONPath=`.status.newest.tag`
// +kubebuilder:printcolumn:name="Count",type=integer,JSONPath=`.status.count`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 230",message="name must be at most 230 characters so slice names fit 253"
// +kubebuilder:validation:XValidation:rule="has(self.spec.oci)",message="exactly one source must be set"

// ReleaseSource is the Schema for the releasesources API.
//
// This kind is deprecated: replaced by OCIReleaseSource (the spec.oci fields lifted one
// level). It is reconciled for one more release, with a Deprecated condition,
// and has no http member.
type ReleaseSource struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec ReleaseSourceSpec `json:"spec"`
	// +optional
	Status ReleaseSourceStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ReleaseSourceList contains a list of ReleaseSource.
type ReleaseSourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ReleaseSource `json:"items"`
}

func init() {
	register(&ReleaseSource{}, &ReleaseSourceList{})
}
