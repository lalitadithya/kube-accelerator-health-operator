package breaker

// NVSentinel: fault-quarantine/pkg/breaker/types.go

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CursorMode is the cursor of a breaker in its ConfigMap: how fault-quarantine goes on after a reset.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: CursorMode
type CursorMode string

// The cursor modes of a breaker.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: CursorModeResume
const (
	// CursorModeResume makes fault-quarantine go on from where it stopped after a reset.
	CursorModeResume CursorMode = "RESUME"
	// CursorModeCreate makes fault-quarantine read the events again after a reset.
	CursorModeCreate CursorMode = "CREATE"
)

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
	// Window is the time in which the breaker counts the cordons. It must be positive.
	Window time.Duration

	// TripPercentage is a window bound in percent of the nodes: 50 is 50%. Zero disables it.
	TripPercentage float64

	// TripMaxNodes is a window bound in nodes. Zero disables it.
	TripMaxNodes int

	// TripMaxCordonedNodes is a cordoned bound in nodes. Zero disables it.
	TripMaxCordonedNodes int

	// TripMaxCordonedPercentage is a cordoned bound in percent of the nodes. Zero disables it.
	TripMaxCordonedPercentage float64

	// K8sClient counts the nodes and the quarantines, and keeps the state in the ConfigMap.
	K8sClient *Client

	// ConfigMapName is the name of the ConfigMap that keeps the state of the breaker.
	ConfigMapName string

	// Policy and Breaker are the PipelinePolicy of the breaker and its name in the policy, for the metric labels.
	Policy, Breaker string

	// ConfigMapNamespace is the namespace of the ConfigMap.
	ConfigMapNamespace string

	// Owner is the owner of a ConfigMap that the breaker creates, or nil for no owner.
	Owner *metav1.OwnerReference
}

// validatePercentageBound rejects a percentage that is NaN, infinite or negative.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: validatePercentageBound
func validatePercentageBound(name string, percentage float64) error {
	if math.IsNaN(percentage) || math.IsInf(percentage, 0) {
		return fmt.Errorf("circuit breaker %s must be a finite number, got %v", name, percentage)
	}

	if percentage < 0 {
		return fmt.Errorf("circuit breaker %s must not be negative, got %v", name, percentage)
	}

	return nil
}

// validateBounds rejects a configuration with a bad percentage, a negative bound or no bound.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: Config.validateBounds
func (c Config) validateBounds() error {
	if err := validatePercentageBound("percentage", c.TripPercentage); err != nil {
		return err
	}

	if err := validatePercentageBound("maxCordonedPercentage", c.TripMaxCordonedPercentage); err != nil {
		return err
	}

	if c.TripMaxNodes < 0 {
		return fmt.Errorf("circuit breaker maxNodes must not be negative, got %d", c.TripMaxNodes)
	}

	if c.TripMaxCordonedNodes < 0 {
		return fmt.Errorf("circuit breaker maxCordonedNodes must not be negative, got %d", c.TripMaxCordonedNodes)
	}

	if c.TripPercentage == 0 && c.TripMaxNodes == 0 &&
		c.TripMaxCordonedNodes == 0 && c.TripMaxCordonedPercentage == 0 {
		return errors.New(
			"circuit breaker requires percentage, maxNodes, maxCordonedNodes or maxCordonedPercentage " +
				"to be set to a positive value")
	}

	return nil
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

	// state is CLOSED or TRIPPED. IsTripped and forceState set it.
	state State
}
