package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ValidationConfiguration

// +kubebuilder:object:root=true

// DeviceConfiguration is the file of the device kinds of the node-agent and the drainer, and no custom resource.
type DeviceConfiguration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec holds the device kinds.
	// +required
	Spec DeviceConfigurationSpec `json:"spec"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ValidationConfigurationSpec

// DeviceConfigurationSpec holds the device kinds.
type DeviceConfigurationSpec struct {
	// Kinds maps the kind of a device in an Incident, such as gpu, to the ways that a pod gets a device of the kind.
	// +optional
	Kinds DeviceKinds `json:"kinds,omitempty"`
}

// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityTypes

// DeviceKinds maps the kind of a device in an Incident, such as gpu, to the ways that a pod gets a device of the kind.
type DeviceKinds map[string]DeviceKind

// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationEntityType

// DeviceKind lists the ways that a pod gets a device of one kind.
type DeviceKind struct {
	// Devices are the ways that a pod gets a device of the kind.
	// +required
	Devices []DeviceSource `json:"devices"`
}

// NVSentinel: data-models/pkg/model/partial_remediation.go: PartialRemediationDevice

// DeviceSource is one way that a pod gets a device: a device plugin with ResourceNames, or a DRA driver.
type DeviceSource struct {
	// ResourceNames are the exact resource names that pods request, such as example.com/gpu.
	// +optional
	ResourceNames []string `json:"resourceNames,omitempty"`

	// ReplicaSeparator separates the device ID from the replica suffix of a shared device, for a device plugin.
	// +optional
	ReplicaSeparator string `json:"replicaSeparator,omitempty"`

	// Driver is the name that the kubelet reports for an allocated DRA device.
	// +optional
	Driver string `json:"driver,omitempty"`

	// DeviceClasses are the DeviceClass names that pods use in their claims.
	// +optional
	DeviceClasses []string `json:"deviceClasses,omitempty"`

	// EntityValueAttribute names the ResourceSlice attribute whose value identifies the device in an Incident.
	// +optional
	EntityValueAttribute string `json:"entityValueAttribute,omitempty"`
}

// AddConfigurationToScheme adds the configuration kinds, which are files and no API resources, to scheme.
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: init
func AddConfigurationToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(
		GroupVersion,
		&DeviceConfiguration{},
		&ValidationTest{},
		&ReadinessConfiguration{},
		&OverrideConfiguration{},
		&PostgreSQLStatements{},
	)

	return nil
}
