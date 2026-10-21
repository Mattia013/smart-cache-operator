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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	AnnotationPrefetch = "cubbit.cache/prefetch"
	AnnotationMode     = "cubbit.cache/mode"
	AnnotationJobIDs   = "cubbit.cache/job-ids"
	SchedulingGateName = "cubbit.cache/warming"
	ModeSync           = "sync"
)

// Payload structure matching the Smart Cache API
type PrefetchRequest struct {
	Bucket          string `json:"bucket"`
	Prefix          string `json:"prefix,omitempty"`
	Priority        string `json:"priority,omitempty"`
	GracePeriod     string `json:"grace_period,omitempty"`
	AccessKeyID     string `json:"access_key_id,omitempty"`
	SecretAccessKey string `json:"secret_access_key,omitempty"`
}

type PrefetchResponse struct {
	JobID string `json:"job_id"`
}

type JobStatusResponse struct {
	JobID             string `json:"job_id"`
	Status            string `json:"status"`
	ObjectsDiscovered int    `json:"objects_discovered"`
	ObjectsCached     int    `json:"objects_cached"`
	ObjectsSkipped    int    `json:"objects_skipped"`
}

// PodReconciler reconciles a Pod object
type PodReconciler struct {
	client.Client
	Scheme             *runtime.Scheme
	HTTPClient         *http.Client
	SmartCacheEndpoint string
}

// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core,resources=pods/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *PodReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// 1. Fetch the Pod
	var pod corev1.Pod
	if err := r.Get(ctx, req.NamespacedName, &pod); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil // Pod not found
		}
		return ctrl.Result{}, err // Error reading the object
	}

	// 2. Filter out irrelevant Pods
	if pod.Annotations == nil {
		return ctrl.Result{}, nil
	}
	prefetchData, hasPrefetch := pod.Annotations[AnnotationPrefetch]
	if !hasPrefetch {
		return ctrl.Result{}, nil
	}

	// 3. Check if the jobs have already been triggered
	jobIDs, hasJobs := pod.Annotations[AnnotationJobIDs]
	if !hasJobs {
		return r.triggerPrefetchJobs(ctx, &pod, prefetchData)
	}
	log.Info("Jobs already triggered, checking mode...", "jobIDs", jobIDs, "mode", pod.Annotations[AnnotationMode])

	// 4. In "Async" mode, return
	if pod.Annotations[AnnotationMode] != ModeSync {
		log.Info("Exiting silently: Pod is not in Sync mode.")
		return ctrl.Result{}, nil
	}

	// 5. In "Sync" mode, check if the gate is already removed
	log.Info("Pod is in Sync mode, checking scheduling gate...")
	if !r.hasSchedulingGate(&pod) {
		log.Info("Exiting silently: Scheduling gate is already removed.")
		return ctrl.Result{}, nil
	}

	// 6. Poll the status of ongoing jobs
	log.Info("Entering Phase 2: Polling job statuses...", "jobIDs", jobIDs)
	return r.pollJobStatuses(ctx, &pod, strings.Split(jobIDs, ","))
}

// SetupWithManager sets up the controller with the Manager.
func (r *PodReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}).
		Named("pod").
		Complete(r)
}

func (r *PodReconciler) triggerPrefetchJobs(ctx context.Context, pod *corev1.Pod, prefetchData string) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var requests []PrefetchRequest
	if err := json.Unmarshal([]byte(prefetchData), &requests); err != nil {
		log.Error(err, "Failed to parse JSON array")
		// Remove gate to prevent infinite hang on bad user input
		return r.removeGate(ctx, pod)
	}

	endpoint := os.Getenv("SMART_CACHE_API_ENDPOINT")
	token := os.Getenv("SMART_CACHE_API_TOKEN")

	if endpoint == "" {
		log.Error(nil, "FATAL: SMART_CACHE_API_ENDPOINT is empty!")
		return ctrl.Result{}, nil
	}
	if token == "" {
		log.Error(nil, "FATAL: SMART_CACHE_API_TOKEN is empty!")
		return ctrl.Result{}, nil
	}

	var jobIDs []string
	for _, req := range requests {
		payloadBytes, err := json.Marshal(req)
		if err != nil {
			log.Error(err, "Failed to marshal request payload")
			continue
		}
		prefetchURL := endpoint + "/_cache/admin/v1/prefetch"
		httpReq, err := http.NewRequest(http.MethodPost, prefetchURL, bytes.NewBuffer(payloadBytes))
		if err != nil {
			log.Error(err, "Failed to construct HTTP request", "url", prefetchURL)
			continue
		}
		httpReq.Header.Set("x-cbt-internal-auth", token)
		httpReq.Header.Set("Content-Type", "application/json")

		resp, err := r.HTTPClient.Do(httpReq)
		if err != nil {
			log.Error(err, "Smart Cache POST network request failed", "bucket", req.Bucket)
			continue
		}

		if resp.StatusCode >= 400 {
			log.Error(fmt.Errorf("HTTP %d", resp.StatusCode), "Smart Cache API rejected request", "bucket", req.Bucket)
			resp.Body.Close()
			continue
		}

		var result PrefetchResponse
		json.NewDecoder(resp.Body).Decode(&result)
		if result.JobID != "" {
			jobIDs = append(jobIDs, result.JobID)
		}
		defer resp.Body.Close()
	}

	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[AnnotationJobIDs] = strings.Join(jobIDs, ",")
	if err := r.Client.Update(ctx, pod); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("Successfully triggered prefetch jobs", "jobIDs", jobIDs)

	if pod.Annotations[AnnotationMode] == ModeSync {
		log.Info("Prefetch jobs triggered in Sync mode. Waiting 5s to check status...", "jobIDs", jobIDs)
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	log.Info("Prefetch jobs triggered in Async mode. Unblocking Pod immediately.")
	return ctrl.Result{}, nil
}

func (r *PodReconciler) removeGate(ctx context.Context, pod *corev1.Pod) (ctrl.Result, error) {
	var newGates []corev1.PodSchedulingGate
	for _, gate := range pod.Spec.SchedulingGates {
		if gate.Name != SchedulingGateName {
			newGates = append(newGates, gate)
		}
	}
	pod.Spec.SchedulingGates = newGates

	if err := r.Update(ctx, pod); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *PodReconciler) hasSchedulingGate(pod *corev1.Pod) bool {
	for _, gate := range pod.Spec.SchedulingGates {
		if gate.Name == SchedulingGateName {
			return true
		}
	}
	return false
}

func (r *PodReconciler) pollJobStatuses(ctx context.Context, pod *corev1.Pod, jobIDs []string) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	allJobsFinished := true

	for _, jobID := range jobIDs {
		if jobID == "" {
			continue
		}

		status, err := r.checkJobStatus(jobID)
		if err != nil {
			log.Error(err, "Network error checking job status, will retry", "jobID", jobID)
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}

		if status.Status == "failed" {
			log.Error(nil, "Smart Cache prefetch job failed! Pod will start without cached data.", "jobID", jobID)
			continue // Treat as finished so we don't stall the pod forever
		}

		// A completed API job is usable only when it found objects and either
		// cached at least one or confirmed that at least one was already cached.
		objectsCached := status.ObjectsCached > 0 || status.ObjectsSkipped > 0
		if status.Status != "completed" || status.ObjectsDiscovered == 0 || !objectsCached {
			log.Info("Prefetch job is not ready to unblock Pod",
				"jobID", jobID,
				"status", status.Status,
				"objectsDiscovered", status.ObjectsDiscovered,
				"objectsCached", status.ObjectsCached,
				"objectsSkipped", status.ObjectsSkipped,
			)
			allJobsFinished = false
			break
		}
	}

	if !allJobsFinished {
		// Poll again while any job is incomplete or has not produced a usable
		// cache result yet.
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	log.Info("All prefetch jobs completed! Unblocking Pod.")

	// Keep the job IDs for observability; the scheduling gate is the source of
	// truth for whether this Pod is still waiting on prefetch.
	// delete(pod.Annotations, AnnotationJobIDs)

	// Remove the scheduling gate to finally start the Pod
	return r.removeGate(ctx, pod) // (Or put your inline gate removal code here)
}

func (r *PodReconciler) checkJobStatus(jobID string) (JobStatusResponse, error) {
	endpoint := os.Getenv("SMART_CACHE_API_ENDPOINT")
	token := os.Getenv("SMART_CACHE_API_TOKEN")

	if endpoint == "" {
		return JobStatusResponse{}, fmt.Errorf("SMART_CACHE_API_ENDPOINT is empty")
	}

	baseURL := strings.TrimRight(endpoint, "/")
	statusURL := fmt.Sprintf("%s/_cache/admin/v1/prefetch/%s", baseURL, jobID)

	httpReq, err := http.NewRequest(http.MethodGet, statusURL, nil)
	if err != nil {
		return JobStatusResponse{}, fmt.Errorf("failed to construct status request: %w", err)
	}

	if token != "" {
		httpReq.Header.Set("x-cbt-internal-auth", token)
	}

	resp, err := r.HTTPClient.Do(httpReq)
	if err != nil {
		return JobStatusResponse{}, fmt.Errorf("network request failed: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return JobStatusResponse{}, fmt.Errorf("failed to read response body: %w", err)
	}
	bodyString := strings.ToLower(strings.TrimSpace(string(bodyBytes)))

	// A newly-created job may not be visible immediately, so treat a missing
	// job as pending rather than unblocking the Pod prematurely.
	if resp.StatusCode == http.StatusNotFound || strings.Contains(bodyString, "job not found") {
		return JobStatusResponse{Status: "pending"}, nil
	}

	if resp.StatusCode >= 400 {
		return JobStatusResponse{}, fmt.Errorf("API returned HTTP %d: %s", resp.StatusCode, bodyString)
	}

	var result JobStatusResponse
	if err := json.Unmarshal(bodyBytes, &result); err != nil {
		return JobStatusResponse{}, fmt.Errorf("failed to decode JSON response: %w, body: %s", err, bodyString)
	}

	return result, nil
}
