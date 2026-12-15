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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// The kinds that publish a catalogue, and the slice naming that tells them apart.
const (
	KindReleaseSource     = "ReleaseSource"
	KindOCIReleaseSource  = "OCIReleaseSource"
	KindHTTPReleaseSource = "HTTPReleaseSource"

	// ReleaseSourceKindLabel is set by the OCIReleaseSource and
	// HTTPReleaseSource kinds on every slice they create. Slices of the
	// deprecated ReleaseSource have no such label; readers treat a missing
	// label as ReleaseSource.
	ReleaseSourceKindLabel = "kuberik.com/release-source-kind"

	// DeprecatedCondition is set on every ReleaseSource: the kind is replaced
	// by OCIReleaseSource and is removed in the next release.
	DeprecatedCondition = "Deprecated"
)

// +kubebuilder:object:generate=false

// ReleaseSourceObject is what the shared reconciler needs from any source
// kind: the common spec members and the shared status.
type ReleaseSourceObject interface {
	metav1.Object
	runtime.Object
	// SourceKind is the Kubernetes kind of the object.
	SourceKind() string
	// SourceInterval is nil when unset (the reconciler defaults it).
	SourceInterval() *metav1.Duration
	SourceSuspend() bool
	SourceRetention() Retention
	// SourceStatus points at the object's status.
	SourceStatus() *ReleaseSourceStatus
}

// SliceKindLetter is the letter that follows the source name in slice names
// created by the kind: <name>-o00000, <name>-h00000. The deprecated
// ReleaseSource keeps <name>-00000.
func SliceKindLetter(kind string) string {
	switch kind {
	case KindOCIReleaseSource:
		return "o"
	case KindHTTPReleaseSource:
		return "h"
	}
	return ""
}

// SliceKindLabelValue is the value of ReleaseSourceKindLabel written for the
// kind; "" means the label is not written.
func SliceKindLabelValue(kind string) string {
	if kind == KindReleaseSource {
		return ""
	}
	return kind
}

func (in *ReleaseSource) SourceKind() string                     { return KindReleaseSource }
func (in *ReleaseSource) SourceInterval() *metav1.Duration       { return in.Spec.Interval }
func (in *ReleaseSource) SourceSuspend() bool                    { return in.Spec.Suspend }
func (in *ReleaseSource) SourceRetention() Retention             { return in.Spec.Retention }
func (in *ReleaseSource) SourceStatus() *ReleaseSourceStatus     { return &in.Status }
func (in *OCIReleaseSource) SourceKind() string                  { return KindOCIReleaseSource }
func (in *OCIReleaseSource) SourceInterval() *metav1.Duration    { return in.Spec.Interval }
func (in *OCIReleaseSource) SourceSuspend() bool                 { return in.Spec.Suspend }
func (in *OCIReleaseSource) SourceRetention() Retention          { return in.Spec.Retention }
func (in *OCIReleaseSource) SourceStatus() *ReleaseSourceStatus  { return &in.Status }
func (in *HTTPReleaseSource) SourceKind() string                 { return KindHTTPReleaseSource }
func (in *HTTPReleaseSource) SourceInterval() *metav1.Duration   { return in.Spec.Interval }
func (in *HTTPReleaseSource) SourceSuspend() bool                { return in.Spec.Suspend }
func (in *HTTPReleaseSource) SourceRetention() Retention         { return in.Spec.Retention }
func (in *HTTPReleaseSource) SourceStatus() *ReleaseSourceStatus { return &in.Status }
