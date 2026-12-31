package options

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// completedOptions is a private wrapper. It makes sure that Complete runs before Run.
type completedOptions struct {
	*Options

	// DeviceKinds are the device kinds of the DeviceConfiguration of --device-config.
	DeviceKinds incidentv1alpha1.DeviceKinds
}
