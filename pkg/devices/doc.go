// Package devices holds the device kinds of the pod device mapper, and the device annotation that the mapper writes on
// a pod.
//
// A partial drain reads them to find the pods of a failed device. The package ports partial_remediation.go and
// pod_device_annotation.go of the data models of NVSentinel. The kind of a device in an Incident, such as GPU, replaces
// the entity type of a health event. The Incident gives the scope of a recovery, so a kind has no scoped actions.
//
// The chart renders the kinds to a JSON file from partialRemediationEntityTypes, the configuration of the pod device
// mapper. A device-plugin entry sets resource names, and a DRA entry sets a driver, DeviceClasses and an attribute.
// The mapper records only the part of a device ID before the replica separator of a shared device. Validate refuses
// a name or a DeviceClass under two kinds, two separators of a resource name, and two attributes of a driver. Then
// the controller-manager does not start.
//
// The specs differ from NVSentinel on purpose: NVSentinel refuses a configuration with no key of device kinds. Here an
// empty path gives no kind, and the drainer then drains the whole node for a device failure.
package devices
