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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kuberikcomv1alpha1 "github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

// defaultHTTPInterval applies when an HTTPReleaseSource has no interval (the
// CRD default is the same).
const defaultHTTPInterval = time.Hour

// HTTPReleaseSourceReconciler reconciles HTTPReleaseSource objects with the
// sync, slicer and catalogue code it shares with the other source kinds. It
// runs in its own controller, so a slow feed never takes a worker from an OCI
// source.
type HTTPReleaseSourceReconciler struct {
	// Core holds the shared clients, limits and per-source memory.
	Core *ReleaseSourceReconciler
	// SourceFactory builds the Source. Nil means the registered HTTP factory.
	SourceFactory source.ObjectFactory
}

// +kubebuilder:rbac:groups=kuberik.com,resources=httpreleasesources,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kuberik.com,resources=httpreleasesources/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kuberik.com,resources=httpreleasesources/finalizers,verbs=update

// Reconcile runs one sync of an HTTPReleaseSource.
func (r *HTTPReleaseSourceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var obj kuberikcomv1alpha1.HTTPReleaseSource
	if err := r.Core.Get(ctx, req.NamespacedName, &obj); err != nil {
		if apierrors.IsNotFound(err) {
			forgetMetrics(kuberikcomv1alpha1.KindHTTPReleaseSource, req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	return r.Core.syncSource(ctx, &obj, syncKind{
		defaultInterval: defaultHTTPInterval,
		newSource: func(ctx context.Context, reader client.Reader) (source.Source, error) {
			f := r.SourceFactory
			if f == nil {
				var err error
				if f, err = source.LookupObject(kuberikcomv1alpha1.KindHTTPReleaseSource); err != nil {
					return nil, err
				}
			}
			return f(ctx, reader, &obj)
		},
	})
}

// SetupWithManager registers the controller.
func (r *HTTPReleaseSourceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return r.Core.setupKind(mgr, &kuberikcomv1alpha1.HTTPReleaseSource{}, "httpreleasesource", r, kuberikcomv1alpha1.KindHTTPReleaseSource)
}
