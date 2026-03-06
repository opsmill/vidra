/*
Copyright 2025.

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
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	infrahubv1alpha1 "github.com/infrahub-operator/vidra/api/v1alpha1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/infrahub-operator/vidra/internal/adapter/infrahub"
	"github.com/infrahub-operator/vidra/internal/adapter/k8s"
	"github.com/infrahub-operator/vidra/internal/domain"
)

type InfrahubWriteBackReconciler struct {
	client.Client
	Scheme         *runtime.Scheme
	RequeueAfter   time.Duration
	InfrahubClient domain.InfrahubClient
}

// +kubebuilder:rbac:groups=infrahub.operators.com,resources=infrahubwritebacks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infrahub.operators.com,resources=infrahubwritebacks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infrahub.operators.com,resources=infrahubwritebacks/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="*",resources="*",verbs=get;list;watch

func (r *InfrahubWriteBackReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Starting WriteBack reconciliation", "request", req.NamespacedName)

	writeBack := &infrahubv1alpha1.InfrahubWriteBack{}
	if err := r.Get(ctx, req.NamespacedName, writeBack); err != nil {
		if errors.IsNotFound(err) {
			logger.Info("InfrahubWriteBack resource not found, skipping")
			return ctrl.Result{}, nil
		}
		return ctrl.Result{RequeueAfter: r.RequeueAfter}, MarkStateFailed(ctx, r.Client, writeBack, err)
	}

	// Mark as running
	if err := MarkState(ctx, r.Client, writeBack, func() {
		writeBack.Status.WriteBackState = infrahubv1alpha1.StateRunning
	}); err != nil {
		logger.Error(err, "Failed to update WriteBackState to Running")
		return ctrl.Result{RequeueAfter: r.RequeueAfter}, err
	}

	apiURL := writeBack.Spec.Source.InfrahubAPIURL

	// Get credentials
	username, password, err := r.getCredentials(ctx, apiURL)
	if err != nil {
		logger.Error(err, "Failed to get credentials")
		return ctrl.Result{RequeueAfter: r.RequeueAfter}, MarkStateFailed(ctx, r.Client, writeBack, err)
	}

	// Login
	token, err := r.InfrahubClient.Login(apiURL, username, password)
	if err != nil {
		logger.Error(err, "Failed to login to Infrahub")
		return ctrl.Result{RequeueAfter: r.RequeueAfter}, MarkStateFailed(ctx, r.Client, writeBack, err)
	}

	// List matching resources
	resources, err := r.listMatchingResources(ctx, writeBack.Spec.ResourceSelector)
	if err != nil {
		logger.Error(err, "Failed to list matching resources")
		return ctrl.Result{RequeueAfter: r.RequeueAfter}, MarkStateFailed(ctx, r.Client, writeBack, err)
	}

	branch := writeBack.Spec.Source.TargetBranch
	if branch == "" {
		branch = "main"
	}

	// Process each matching resource
	var processedResources []infrahubv1alpha1.ProcessedResourceStatus
	for _, res := range resources {
		resName := res.GetName()
		resNamespace := res.GetNamespace()
		resVersion := res.GetResourceVersion()

		// Check if already processed with the same resourceVersion
		if r.isAlreadyProcessed(writeBack, resName, resNamespace, resVersion) {
			// Carry forward the existing status
			for _, ps := range writeBack.Status.ProcessedResources {
				if ps.Name == resName && ps.Namespace == resNamespace {
					processedResources = append(processedResources, ps)
					break
				}
			}
			continue
		}

		// Process each mapping
		for _, mapping := range writeBack.Spec.Mappings {
			// Resolve the Infrahub object ID
			objectID, err := resolveValueSource(res, mapping.InfrahubIDFrom)
			if err != nil {
				logger.Error(err, "Failed to resolve Infrahub object ID", "resource", resName)
				continue
			}

			if objectID == "" {
				logger.Info("Infrahub object ID is empty, skipping", "resource", resName)
				continue
			}

			// Build attribute map
			attributes := make(map[string]string)
			for _, attrMap := range mapping.AttributeMappings {
				val, err := extractFieldValue(res, attrMap.ResourceFieldPath)
				if err != nil {
					logger.Error(err, "Failed to extract field value",
						"resource", resName, "fieldPath", attrMap.ResourceFieldPath)
					continue
				}
				attributes[attrMap.InfrahubAttribute] = val
			}

			if len(attributes) == 0 {
				logger.Info("No attributes to write back, skipping", "resource", resName)
				continue
			}

			// Build and execute mutation
			mutation := infrahub.BuildObjectMutation(mapping.InfrahubKind, objectID, attributes)
			if err := r.InfrahubClient.RunMutation(apiURL, branch, mutation, token); err != nil {
				logger.Error(err, "Failed to run mutation",
					"resource", resName, "infrahubKind", mapping.InfrahubKind)
				return ctrl.Result{RequeueAfter: r.RequeueAfter}, MarkStateFailed(ctx, r.Client, writeBack, err)
			}

			logger.Info("Successfully wrote back attributes to Infrahub",
				"resource", resName, "infrahubKind", mapping.InfrahubKind, "objectID", objectID)

			processedResources = append(processedResources, infrahubv1alpha1.ProcessedResourceStatus{
				Name:             resName,
				Namespace:        resNamespace,
				InfrahubObjectID: objectID,
				LastWriteBack:    metav1.Now(),
				ResourceVersion:  resVersion,
			})
		}
	}

	// Update status
	if err := MarkState(ctx, r.Client, writeBack, func() {
		writeBack.Status.WriteBackState = infrahubv1alpha1.StateSucceeded
		writeBack.Status.LastWriteBackTime = metav1.Now()
		writeBack.Status.LastError = ""
		writeBack.Status.ProcessedResources = processedResources
	}); err != nil {
		logger.Error(err, "Failed to update WriteBackState to Succeeded")
		return ctrl.Result{RequeueAfter: r.RequeueAfter}, err
	}

	return ctrl.Result{RequeueAfter: r.RequeueAfter}, nil
}

// getCredentials fetches Infrahub API credentials from Kubernetes Secret
func (r *InfrahubWriteBackReconciler) getCredentials(ctx context.Context, apiURL string) (string, string, error) {
	secretList := &v1.SecretList{}

	trimmedAPIURL := strings.TrimPrefix(strings.Split(apiURL, ":")[1], "//")
	if err := k8s.GetSortedListByLabel(ctx, r.Client, "infrahub-api-url", trimmedAPIURL, secretList); err != nil {
		return "", "", fmt.Errorf("no secret found with InfrahubAPIURL: %s, error: %w", apiURL, err)
	}

	var usernameRaw, passwordRaw []byte
	var found bool

	for _, secret := range secretList.Items {
		if u, uok := secret.Data["username"]; uok {
			if p, pok := secret.Data["password"]; pok {
				usernameRaw = u
				passwordRaw = p
				found = true
				break
			}
		}
	}

	if !found {
		return "", "", fmt.Errorf("no secret found with both username and password fields")
	}

	return string(bytes.TrimSpace(usernameRaw)), string(bytes.TrimSpace(passwordRaw)), nil
}

// listMatchingResources dynamically lists K8s resources matching the selector
func (r *InfrahubWriteBackReconciler) listMatchingResources(
	ctx context.Context, selector infrahubv1alpha1.ResourceSelector,
) ([]unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.FromAPIVersionAndKind(selector.APIVersion, selector.Kind))

	var listOpts []client.ListOption
	if selector.Namespace != "" {
		listOpts = append(listOpts, client.InNamespace(selector.Namespace))
	}
	if len(selector.LabelSelector) > 0 {
		listOpts = append(listOpts, client.MatchingLabels(selector.LabelSelector))
	}

	if err := r.List(ctx, list, listOpts...); err != nil {
		return nil, fmt.Errorf("failed to list resources (%s/%s): %w", selector.APIVersion, selector.Kind, err)
	}

	return list.Items, nil
}

// isAlreadyProcessed checks if a resource was already processed with the same version
func (r *InfrahubWriteBackReconciler) isAlreadyProcessed(
	writeBack *infrahubv1alpha1.InfrahubWriteBack,
	name, namespace, resourceVersion string,
) bool {
	for _, ps := range writeBack.Status.ProcessedResources {
		if ps.Name == name && ps.Namespace == namespace && ps.ResourceVersion == resourceVersion {
			return true
		}
	}
	return false
}

// resolveValueSource extracts a value from an unstructured resource based on a ValueSource
func resolveValueSource(res unstructured.Unstructured, source infrahubv1alpha1.ValueSource) (string, error) {
	if source.ResourceAnnotation != "" {
		annotations := res.GetAnnotations()
		if annotations == nil {
			return "", fmt.Errorf("resource has no annotations")
		}
		val, ok := annotations[source.ResourceAnnotation]
		if !ok {
			return "", fmt.Errorf("annotation %q not found", source.ResourceAnnotation)
		}
		return val, nil
	}

	if source.ResourceFieldPath != "" {
		return extractFieldValue(res, source.ResourceFieldPath)
	}

	return "", fmt.Errorf("no value source specified (need resourceAnnotation or resourceFieldPath)")
}

// extractFieldValue extracts a value from an unstructured resource using a dot-separated field path.
// For Secret data fields (path starting with "data."), values are base64-decoded automatically.
func extractFieldValue(res unstructured.Unstructured, fieldPath string) (string, error) {
	parts := strings.Split(fieldPath, ".")
	if len(parts) == 0 {
		return "", fmt.Errorf("empty field path")
	}

	obj := res.Object
	for i, part := range parts[:len(parts)-1] {
		nested, ok := obj[part]
		if !ok {
			return "", fmt.Errorf("field %q not found at path segment %d", part, i)
		}
		nestedMap, ok := nested.(map[string]interface{})
		if !ok {
			return "", fmt.Errorf("field %q at segment %d is not a map", part, i)
		}
		obj = nestedMap
	}

	lastKey := parts[len(parts)-1]
	val, ok := obj[lastKey]
	if !ok {
		return "", fmt.Errorf("field %q not found", lastKey)
	}

	strVal := fmt.Sprintf("%v", val)

	// Auto-decode base64 for Secret data fields
	if res.GetKind() == "Secret" && len(parts) >= 2 && parts[0] == "data" {
		decoded, err := base64.StdEncoding.DecodeString(strVal)
		if err == nil {
			strVal = string(decoded)
		}
	}

	return strVal, nil
}

func (r *InfrahubWriteBackReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.InfrahubClient = infrahub.NewClient()

	cfg := mgr.GetConfig()
	scheme := mgr.GetScheme()

	nonCachedClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("failed to create non-cached client: %w", err)
	}

	if err := r.InitConfigWithClient(context.Background(), nonCachedClient, "app", "vidra"); err != nil {
		return fmt.Errorf("failed to initialize config: %w", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&infrahubv1alpha1.InfrahubWriteBack{},
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&v1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.findWriteBackForSecret),
			builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})).
		Complete(r)
}

// findWriteBackForSecret maps a Secret change to InfrahubWriteBack reconcile requests
func (r *InfrahubWriteBackReconciler) findWriteBackForSecret(ctx context.Context, obj client.Object) []reconcile.Request {
	logger := log.FromContext(ctx)

	writeBackList := &infrahubv1alpha1.InfrahubWriteBackList{}
	if err := r.List(ctx, writeBackList); err != nil {
		logger.Error(err, "Failed to list InfrahubWriteBack resources")
		return nil
	}

	var requests []reconcile.Request
	secretLabels := obj.GetLabels()

	for _, wb := range writeBackList.Items {
		sel := wb.Spec.ResourceSelector
		// Only match Secrets
		if sel.Kind != "Secret" || (sel.APIVersion != "v1" && sel.APIVersion != "") {
			continue
		}
		// Check namespace
		if sel.Namespace != "" && sel.Namespace != obj.GetNamespace() {
			continue
		}
		// Check labels
		if labelsMatch(sel.LabelSelector, secretLabels) {
			requests = append(requests, reconcile.Request{
				NamespacedName: client.ObjectKeyFromObject(&wb),
			})
		}
	}

	return requests
}

// labelsMatch checks if all required labels are present with matching values
func labelsMatch(required map[string]string, actual map[string]string) bool {
	for k, v := range required {
		if actual[k] != v {
			return false
		}
	}
	return true
}

// InitConfigWithClient initializes the InfrahubWriteBackReconciler configuration
func (r *InfrahubWriteBackReconciler) InitConfigWithClient(ctx context.Context, k8sClient client.Client, labelKey, labelValue string) error {
	const defaultRequeue = 30 * time.Second

	r.RequeueAfter = defaultRequeue

	var configMaps v1.ConfigMapList
	if err := k8s.GetSortedListByLabel(ctx, k8sClient, labelKey, labelValue, &configMaps); err != nil {
		if strings.Contains(err.Error(), "no resources found with label") {
			return nil
		}
		return err
	}

	if len(configMaps.Items) == 0 {
		return nil
	}

	for _, cm := range configMaps.Items {
		if requeueAfter, ok := cm.Data["requeueWriteBackAfter"]; ok {
			duration, err := time.ParseDuration(requeueAfter)
			if err == nil && duration > 0 {
				r.RequeueAfter = duration
			}
			break
		}
	}

	return nil
}
