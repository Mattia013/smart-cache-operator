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

package v1

import (
	"context"
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// nolint:unused
// log is for logging in this package.
var podlog = logf.Log.WithName("pod-resource")

// SetupPodWebhookWithManager registers the webhook for Pod in the manager.
func SetupPodWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &corev1.Pod{}).
		WithDefaulter(&PodDefaulter{}).
		Complete()
}

// +kubebuilder:webhook:path=/mutate--v1-pod,mutating=true,failurePolicy=fail,sideEffects=None,groups="",resources=pods,verbs=create;update,versions=v1,name=mpod-v1.kb.io,admissionReviewVersions=v1

// PodDefaulter struct is responsible for setting default values on the custom resource of the
// Kind Pod when those are created or updated.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as it is used only for temporary operations and does not need to be deeply copied.
type PodDefaulter struct {
}

const (
	AnnotationPrefetch = "cubbit.cache/prefetch"
	AnnotationMode     = "cubbit.cache/mode"
	SchedulingGateName = "cubbit.cache/warming"
	ModeSync           = "sync"
)

// Default implements admission.Defaulter so a webhook will be registered for the Kind Pod.
func (d *PodDefaulter) Default(_ context.Context, obj *corev1.Pod) error {
	// podlog.Info("Defaulting for Pod", "name", obj.GetName())

	if obj.Annotations == nil {
		return nil
	}

	prefetchData, hasPrefetch := obj.Annotations[AnnotationPrefetch]
	if !hasPrefetch || prefetchData == "" {
        return nil
    }

	if !json.Valid([]byte(prefetchData)) {
		podlog.Info("Invalid JSON in prefetch annotation, skipping gate injection, pod", obj.GetName(), "namespace", obj.GetNamespace())
	}
	if _, hasJobs := obj.Annotations["cubbit.cache/job-ids"]; hasJobs {
		return nil
	}

	mode := obj.Annotations[AnnotationMode]

	if mode == ModeSync {
		// Verify the gate is not already set
		for _, gate := range obj.Spec.SchedulingGates {
			if gate.Name == SchedulingGateName {
				podlog.Info("Scheduling gate already present, skipping injection", "pod", obj.GetName(), "namespace", obj.GetNamespace())
				return nil
			}
		}

		obj.Spec.SchedulingGates = append(obj.Spec.SchedulingGates, corev1.PodSchedulingGate{
			Name: SchedulingGateName,
		})

		podlog.Info("Injected scheduling gate for sync cache warming", "pod", obj.GetName(), "namespace", obj.GetNamespace())
	} else {
		podlog.Info("Proceeding in async mode (no scheduling gate)", "pod", obj.GetName(), "namespace", obj.GetNamespace())
	}

	return nil
}
