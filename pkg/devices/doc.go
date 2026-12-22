// Package devices holds the device annotation that the node-agent writes on a pod, and loads the DeviceConfiguration.
//
// A partial drain reads them to find the pods of a failed device. The package ports pod_device_annotation.go of the
// data models of NVSentinel, and the checks of partial_remediation.go. The annotation keeps the format of NVSentinel,
// with the key accelerator-health.node.x-k8s.io/devices in place of dgxc.nvidia.com/devices.
//
// The DeviceConfiguration is a kind of the API in a YAML file, and no custom resource, as the ValidationConfiguration
// of the lifecycle-manager of NVSentinel. Load decodes it strictly: an unknown field is an error. The kind of a device
// in an Incident, such as gpu, replaces the entity type of a health event, and has no scoped actions. A drain finds a
// kind by an exact match, so a kind has lowercase letters only, as a component kind.
//
// A device-plugin entry sets resource names, and a DRA entry sets a driver, DeviceClasses and an attribute. Load
// refuses a name or a DeviceClass under two kinds, two separators of a resource name, and two attributes of a driver.
// Then the node-agent and the controller-manager do not start. The node-agent requires the file. For the
// controller-manager, an empty path gives no kind.
package devices
