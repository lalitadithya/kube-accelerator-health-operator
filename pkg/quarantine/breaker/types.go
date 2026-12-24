package breaker

// NVSentinel: fault-quarantine/pkg/breaker/types.go

import (
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// CursorMode is the cursor of a breaker in its ConfigMap. The stage supports only RESUME.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: CursorMode
type CursorMode string

// CursorModeResume is the cursor that the stage writes, and the only cursor with which the stage starts.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: CursorModeResume
const CursorModeResume CursorMode = "RESUME"

// State is the state of a circuit breaker.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: State
type State string

// StatusKey is the key of the state in the data of the ConfigMap of a breaker.
const StatusKey = "status"

// ConfigMapName returns circuit-breaker-<policy>-<breaker>, the name of the ConfigMap of a breaker of a policy.
func ConfigMapName(policy, circuitBreaker string) string {
	return "circuit-breaker-" + policy + "-" + circuitBreaker
}

// The states of a breaker.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: StateClosed
const (
	// StateClosed is the state of a breaker that lets the quarantine stage go on.
	StateClosed State = "CLOSED"
	// StateTripped is the state of a breaker that stops the quarantine stage until a reset.
	StateTripped State = "TRIPPED"
)

// Config is the configuration of a circuit breaker: its window, its bounds and its ConfigMap.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: Config
type Config struct {
	// Window is the time in which the breaker counts the cordons: from 1s to 24h, as the CRD allows.
	Window time.Duration

	// MaxQuarantinedInWindow is the bound of the cordons in Window: a number or a percentage of the nodes, or nil.
	MaxQuarantinedInWindow *intstr.IntOrString

	// MaxQuarantined is the bound of the nodes in quarantine: a number or a percentage of the nodes, or nil.
	MaxQuarantined *intstr.IntOrString

	// K8sClient counts the nodes and the quarantines, and keeps the state in the ConfigMap.
	K8sClient *Client

	// ConfigMapName is the name of the ConfigMap that keeps the state of the breaker.
	ConfigMapName string

	// Policy is the PipelinePolicy of the breaker, for the metric labels.
	Policy string

	// Breaker is the name of the breaker in its policy, for the metric labels.
	Breaker string

	// ConfigMapNamespace is the namespace of the ConfigMap.
	ConfigMapNamespace string

	// Owner is the owner of a ConfigMap that the breaker creates, or nil for no owner.
	Owner *metav1.OwnerReference
}

// SlidingWindowBreaker is a circuit breaker of a PipelinePolicy that counts each cordoned node once in its window.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: slidingWindowBreaker
type SlidingWindowBreaker struct {
	// cfg is the configuration of the breaker.
	cfg Config
	// mu guards the fields below.
	mu sync.RWMutex

	// bucketSize is the duration of a bucket: one second.
	bucketSize time.Duration
	// buckets counts the cordons of each bucket, from the oldest to the newest. A window of 5 minutes has 300 buckets.
	buckets []int
	// startTime is the start of buckets[0].
	startTime time.Time

	// nodeToIndex gives the bucket of the last cordon of each node, so the window counts each node once.
	nodeToIndex map[string]int
	// indexToNodes gives the nodes of each bucket.
	indexToNodes map[int]map[string]bool

	// state is CLOSED or TRIPPED. NewSlidingWindowBreaker and trip set it.
	state State
}
