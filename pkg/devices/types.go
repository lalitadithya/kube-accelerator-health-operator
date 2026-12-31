package devices

// DeviceAnnotation is the value of the annotation: the devices of the pod.
// NVSentinel: data-models/pkg/model/pod_device_annotation.go: DeviceAnnotation
type DeviceAnnotation struct {
	// Devices maps the resource name of a device plugin, or the name of a DRA driver, to the IDs of the devices.
	Devices map[string][]string `json:"devices"`
}
