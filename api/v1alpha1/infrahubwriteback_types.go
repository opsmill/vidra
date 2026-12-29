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
	Source InfrahubWriteBackSource `json:"source"`

	// Rules define which values of which Kubernetes resources are recorded on which Infrahub nodes
	// +kubebuilder:validation:MinItems=1
	Rules []WriteBackRule `json:"rules"`
}

// InfrahubWriteBackSource identifies the Infrahub branch that receives the values
type InfrahubWriteBackSource struct {
	// URL for the Infrahub API (e.g., https://infrahub.example.com)
	// +kubebuilder:validation:Pattern="^(http|https)://[a-zA-Z0-9.-]+(:[0-9]+)?(?:/[a-zA-Z0-9-]+)*$"
	InfrahubAPIURL string `json:"infrahubAPIURL"`

	// The branch in Infrahub that receives the values
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:default:="main"
	TargetBranch string `json:"targetBranch,omitempty"`
}

// WriteBackRule records values of the selected Kubernetes resources, each resource on one Infrahub node
type WriteBackRule struct {
	// Resources are the kinds of Kubernetes resources that the rule selects
	// +kubebuilder:validation:MinItems=1
	Resources []WriteBackResourceKinds `json:"resources"`

	// Namespace of the resources (default: every namespace)
	// +optional
	Namespace string `json:"namespace,omitempty"`

	// LabelSelector restricts the rule to the resources with these labels (default: every resource)
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`

	// Node identifies the Infrahub node of each resource. The node must exist: it is never created
	Node WriteBackNode `json:"node"`

	// Attributes maps the name of each Infrahub attribute to the source of its value in the resource
	// +kubebuilder:validation:MinProperties=1
	Attributes map[string]AttributeSource `json:"attributes"`
}

// WriteBackResourceKinds are kinds of one Kubernetes API version
type WriteBackResourceKinds struct {
	// APIVersion of the resources (e.g., "v1", "ec2.aws.upbound.io/v1beta1")
	// +kubebuilder:validation:MinLength=1
	APIVersion string `json:"apiVersion"`

	// Kinds of the resources (e.g., "Secret", "VPC")
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:items:MinLength=1
	Kinds []string `json:"kinds"`
}

// WriteBackNode identifies an Infrahub node by its human friendly ID
type WriteBackNode struct {
	// Kind of the Infrahub node, with its namespace (e.g., "InfraCloudResource")
	// +kubebuilder:validation:Pattern="^[A-Z][a-zA-Z0-9]+$"
	Kind string `json:"kind"`

	// HumanFriendlyID contains the source of each element, in the order of human_friendly_id in the Infrahub schema
	// +kubebuilder:validation:MinItems=1
	HumanFriendlyID []IdentifierSource `json:"humanFriendlyID"`
}

// IdentifierSource reads one element of the human friendly ID of an Infrahub node
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:MaxProperties=1
type IdentifierSource struct {
	ValueSource `json:",inline"`
}

// AttributeSource reads the value of one Infrahub attribute
// +kubebuilder:validation:XValidation:rule="(has(self.field) ? 1 : 0) + (has(self.annotation) ? 1 : 0) + (has(self.label) ? 1 : 0) == 1",message="exactly one of field, annotation and label must be set"
type AttributeSource struct {
	ValueSource `json:",inline"`

	// Default is recorded while the resource does not have the value. Without it, the attribute keeps its last value
	// +optional
	// +kubebuilder:validation:MinLength=1
	Default string `json:"default,omitempty"`
}

// ValueSource reads one value of a Kubernetes resource. Exactly one of its fields is set
type ValueSource struct {
	// Field is a dot-separated path (e.g., "status.atProvider.id"). The values of a Secret under "data." are decoded
	// +optional
	// +kubebuilder:validation:Pattern="^[^.]+([.][^.]+)*$"
	Field string `json:"field,omitempty"`

	// Annotation is the key of an annotation
	// +optional
	// +kubebuilder:validation:MinLength=1
	Annotation string `json:"annotation,omitempty"`

	// Label is the key of a label
	// +optional
	// +kubebuilder:validation:MinLength=1
	Label string `json:"label,omitempty"`
}

// InfrahubWriteBackStatus defines the observed state of InfrahubWriteBack
type InfrahubWriteBackStatus struct {
	// WriteBackState is Failed when a resource or a rule failed, Pending when a resource still waits for a value, and
	// Succeeded otherwise
	// +kubebuilder:validation:Enum=Pending;Succeeded;Failed
	WriteBackState State `json:"writeBackState,omitempty"`

	// Recorded is the number of resources whose values are all recorded in Infrahub
	// +optional
	Recorded *int32 `json:"recorded,omitempty"`

	// Waiting is the number of resources that do not have all their values yet
	// +optional
	Waiting *int32 `json:"waiting,omitempty"`

	// Failed is the number of resources with an error
	// +optional
	Failed *int32 `json:"failed,omitempty"`

	// LastError summarizes the current failures and names their resources
	LastError string `json:"lastError,omitempty"`

	// Message names the rules that select no resource
	Message string `json:"message,omitempty"`

	// Resources contains the result of each rule for each resource that it selects
	Resources []WriteBackResourceStatus `json:"resources,omitempty"`
}

// WriteBackResourceState is the result of a rule for one resource
// +kubebuilder:validation:Enum=Recorded;Waiting;Failed
type WriteBackResourceState string

const (
	// ResourceRecorded means that Infrahub contains every value of the resource
	ResourceRecorded WriteBackResourceState = "Recorded"
	// ResourceWaiting means that the resource does not have all its values yet
	ResourceWaiting WriteBackResourceState = "Waiting"
	// ResourceFailed means that a value could not be read or recorded
	ResourceFailed WriteBackResourceState = "Failed"
)

// WriteBackResourceStatus is the result of one rule for one resource
type WriteBackResourceStatus struct {
	// APIVersion of the resource
	APIVersion string `json:"apiVersion"`
	// Kind of the resource
	Kind string `json:"kind"`
	// Namespace of the resource
	Namespace string `json:"namespace,omitempty"`
	// Name of the resource
	Name string `json:"name"`
	// Node is the Infrahub node of the resource
	Node WriteBackNodeStatus `json:"node"`
	// State of the resource
	State WriteBackResourceState `json:"state"`
	// Message names the missing values, or explains the failure
	Message string `json:"message,omitempty"`
	// LastWriteBackTime is the last time that a value of the resource was written to Infrahub
	// +optional
	LastWriteBackTime *metav1.Time `json:"lastWriteBackTime,omitempty"`
}

// WriteBackNodeStatus identifies the Infrahub node of a resource
type WriteBackNodeStatus struct {
	// Kind of the Infrahub node
	Kind string `json:"kind"`
	// HumanFriendlyID of the Infrahub node. It is empty when the resource does not have every element
	HumanFriendlyID []string `json:"humanFriendlyID,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.writeBackState`
// +kubebuilder:printcolumn:name="Recorded",type=integer,JSONPath=`.status.recorded`
// +kubebuilder:printcolumn:name="Waiting",type=integer,JSONPath=`.status.waiting`
// +kubebuilder:printcolumn:name="Failed",type=integer,JSONPath=`.status.failed`
// +kubebuilder:printcolumn:name="Error",type=string,JSONPath=`.status.lastError`
// +kubebuilder:printcolumn:name="Message",type=string,priority=1,JSONPath=`.status.message`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// InfrahubWriteBack is the Schema for the infrahubwritebacks API
type InfrahubWriteBack struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec defines the desired state of InfrahubWriteBack
	Spec InfrahubWriteBackSpec `json:"spec"`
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
