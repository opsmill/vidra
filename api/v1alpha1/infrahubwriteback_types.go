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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// InfrahubWriteBackSpec defines the desired state of InfrahubWriteBack
type InfrahubWriteBackSpec struct {
	// Source contains the Infrahub connection information
	Source InfrahubSyncSource `json:"source" protobuf:"bytes,1,name=source"`

	// ResourceSelector identifies which Kubernetes resources to watch for write-back data
	ResourceSelector ResourceSelector `json:"resourceSelector" protobuf:"bytes,2,name=resourceSelector"`

	// Mappings defines how watched resource fields map to Infrahub object attributes
	Mappings []WriteBackMapping `json:"mappings" protobuf:"bytes,3,rep,name=mappings"`
}

// ResourceSelector identifies Kubernetes resources to watch. Generic — works with any resource type.
type ResourceSelector struct {
	// APIVersion of the resource to watch (e.g., "v1", "tf.upbound.io/v1beta1")
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	APIVersion string `json:"apiVersion" protobuf:"bytes,1,name=apiVersion"`

	// Kind of the resource to watch (e.g., "Secret", "Workspace", "Bucket")
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Kind string `json:"kind" protobuf:"bytes,2,name=kind"`

	// LabelSelector filters resources by labels
	// +kubebuilder:validation:Optional
	LabelSelector map[string]string `json:"labelSelector,omitempty" protobuf:"bytes,3,rep,name=labelSelector"`

	// Namespace to watch for resources (empty = all namespaces)
	// +kubebuilder:validation:Optional
	Namespace string `json:"namespace,omitempty" protobuf:"bytes,4,name=namespace"`
}

// WriteBackMapping defines how a watched resource maps to an Infrahub object
type WriteBackMapping struct {
	// InfrahubKind is the full Infrahub object kind (e.g., "CustomerManagementSupportBucket")
	// +kubebuilder:validation:Required
	InfrahubKind string `json:"infrahubKind" protobuf:"bytes,1,name=infrahubKind"`

	// InfrahubIDFrom specifies how to resolve the Infrahub object ID from the watched resource
	// +kubebuilder:validation:Required
	InfrahubIDFrom ValueSource `json:"infrahubIDFrom" protobuf:"bytes,2,name=infrahubIDFrom"`

	// AttributeMappings maps resource fields to Infrahub object attributes
	AttributeMappings []AttributeMapping `json:"attributeMappings" protobuf:"bytes,3,rep,name=attributeMappings"`
}

// ValueSource resolves a value from a watched Kubernetes resource
type ValueSource struct {
	// ResourceAnnotation reads the value from a resource annotation key
	// +kubebuilder:validation:Optional
	ResourceAnnotation string `json:"resourceAnnotation,omitempty" protobuf:"bytes,1,name=resourceAnnotation"`

	// ResourceFieldPath reads the value from a dot-separated field path (e.g., "status.atProvider.id")
	// +kubebuilder:validation:Optional
	ResourceFieldPath string `json:"resourceFieldPath,omitempty" protobuf:"bytes,2,name=resourceFieldPath"`
}

// AttributeMapping maps a Kubernetes resource field to an Infrahub object attribute
type AttributeMapping struct {
	// ResourceFieldPath is a dot-separated path into the resource
	// (e.g., "data.access_key_id" for Secrets, "status.atProvider.id" for Crossplane MRs)
	// +kubebuilder:validation:Required
	ResourceFieldPath string `json:"resourceFieldPath" protobuf:"bytes,1,name=resourceFieldPath"`

	// InfrahubAttribute is the Infrahub attribute name to write to
	// +kubebuilder:validation:Required
	InfrahubAttribute string `json:"infrahubAttribute" protobuf:"bytes,2,name=infrahubAttribute"`
}

// InfrahubWriteBackStatus defines the observed state of InfrahubWriteBack
type InfrahubWriteBackStatus struct {
	// WriteBackState indicates the current state of the write-back operation
	// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed;Stale
	WriteBackState State `json:"writeBackState,omitempty"`

	// LastError provides details about the last error encountered
	LastError string `json:"lastError,omitempty"`

	// LastWriteBackTime indicates the last successful write-back
	LastWriteBackTime metav1.Time `json:"lastWriteBackTime,omitempty"`

	// ProcessedResources tracks which resources have been written back
	ProcessedResources []ProcessedResourceStatus `json:"processedResources,omitempty"`
}

// ProcessedResourceStatus tracks the write-back state for a single resource
type ProcessedResourceStatus struct {
	// Name of the resource
	Name string `json:"name"`
	// Namespace of the resource
	Namespace string `json:"namespace,omitempty"`
	// InfrahubObjectID that was updated
	InfrahubObjectID string `json:"infrahubObjectID"`
	// LastWriteBack timestamp
	LastWriteBack metav1.Time `json:"lastWriteBack"`
	// ResourceVersion of the resource when last processed
	ResourceVersion string `json:"resourceVersion"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// InfrahubWriteBack is the Schema for the infrahubwritebacks API
type InfrahubWriteBack struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec defines the desired state of InfrahubWriteBack
	Spec InfrahubWriteBackSpec `json:"spec,omitempty"`
	// Status defines the observed state of InfrahubWriteBack
	Status InfrahubWriteBackStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// InfrahubWriteBackList contains a list of InfrahubWriteBack
type InfrahubWriteBackList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []InfrahubWriteBack `json:"items"`
}

func init() {
	SchemeBuilder.Register(&InfrahubWriteBack{}, &InfrahubWriteBackList{})
}
