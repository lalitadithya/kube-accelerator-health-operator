package gang

// The name of the gang ConfigMap, its data keys, and the values that a check gets.
const (
	// ConfigMapPrefix is the prefix of the name of each gang ConfigMap.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: ConfigMapPrefix
	ConfigMapPrefix = "preflight-"

	// DataKeyExpectedCount is the data key of the size of the gang.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyExpectedCount
	DataKeyExpectedCount = "expected_count"

	// DataKeyMasterAddr is the data key of the IP of the pod of rank 0.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyMasterAddr
	DataKeyMasterAddr = "master_addr"

	// DataKeyMasterPort is the data key of MasterPort.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyMasterPort
	DataKeyMasterPort = "master_port"

	// DataKeyPeers is the data key of the peers: a line podName;podIP;rank;checkNames for each, in the order of the names.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyPeers
	DataKeyPeers = "peers"

	// DataKeyGangID is the data key of the ID of the gang.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyGangID
	DataKeyGangID = "gang_id"

	// MasterPort is the port of the bootstrap of PyTorch distributed on the pod of rank 0.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DefaultMasterPort
	MasterPort = 29500

	// ConfigMapMountPath is the path of the gang ConfigMap in each check, and the value of GANG_CONFIG_DIR.
	// NVSentinel: preflight/pkg/config/config.go: GangCoordinationConfig.setDefaults
	ConfigMapMountPath = "/etc/preflight"

	// MaxLength is the longest name of a Kubernetes object or label value.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: MaxLength
	MaxLength = 63
)
