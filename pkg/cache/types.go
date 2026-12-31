package cache

// NodeIndex is the field index of the pods by the name of their node. The index has no DaemonSet pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeIndex
const NodeIndex = "spec.nodeName"

// ValidationRequestNodeField indexes the ValidationRequests by the names of the nodes that they target.
const ValidationRequestNodeField = ".spec.targets.name"

// IncidentNodeField indexes the Incidents by the name of their Node, from spec.nodeMeta.
const IncidentNodeField = ".spec.nodeMeta.name"

// GangIndex is the field index of the gang pods by the name of the ConfigMap of their gang volume.
const GangIndex = ".spec.volumes.gangConfigMap"

// DrainRequestIncidentField indexes the DrainRequests by the UID of the Incident that controls them.
const DrainRequestIncidentField = ".metadata.ownerReferences.incidentUID"

// conditionsField is the JSON name of the conditions in the status of a Node.
const conditionsField = "conditions"

// The path segments of the Node fields that the cache can prune.
// NVSentinel: commons/pkg/nodecache/keys.go: labelsSegment
const (
	// labelsSegment is the path segment of the labels in the metadata.
	labelsSegment = "labels"
	// annotationsSegment is the path segment of the annotations in the metadata.
	annotationsSegment = "annotations"
	// statusSegment is the path segment of the status of a Node.
	statusSegment = "status"
)

// GangConfigVolumeName is the name of the volume with the ConfigMap of the peers that the webhook adds to a gang pod.
// NVSentinel: preflight/pkg/gang/types/types.go: GangConfigVolumeName
const GangConfigVolumeName = "accelerator-health-gang-config"
