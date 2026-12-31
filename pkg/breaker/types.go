package breaker

// NVSentinel: fault-quarantine/pkg/breaker/types.go

import (
	"time"

	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// State is the state of a circuit breaker.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: State
type State string

// The states of a breaker.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: StateClosed
const (
	// StateClosed is the state of a breaker that lets the quarantines of its rule start.
	StateClosed State = "CLOSED"
	// StateTripped is the state of a breaker that pauses the work of its rule until a reset.
	StateTripped State = "TRIPPED"
)

// The ConfigMap of the breaker of a rule.
const (
	// configMapPrefix starts the name of the ConfigMap of the breaker of a rule: circuit-breaker-<rule>.
	configMapPrefix = "circuit-breaker-"
	// StateKey is the key of the state of the breaker in its ConfigMap.
	StateKey = "state"
)

// Config is the input of a load: the policies, and the clients of their ConfigMaps, of the Incidents and of the Nodes.
type Config struct {
	// Policies are the PipelinePolicies that the process read at its start.
	Policies *pipelinepolicy.Policies

	// ConfigMaps reads and writes the ConfigMaps of the breakers, in the namespace of the release.
	ConfigMaps typedcorev1.ConfigMapInterface

	// APIReader lists the Incidents from the API server.
	APIReader client.Reader

	// Cache has the informer of the Nodes, which counts the Nodes of the pool of each breaker.
	Cache ctrlcache.Cache
}

// breakers is the state of the package: the circuit breaker of each rule, and the client of their ConfigMaps.
type breakers struct {
	// rules are the breakers of the rules with an enabled circuit breaker, by the name of the rule.
	rules map[string]*slidingWindowBreaker

	// configMaps reads and writes the ConfigMaps of the breakers.
	configMaps typedcorev1.ConfigMapInterface
}

// The bounds of the window limit of a breaker, in the label bound of its metric.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: boundFleetSize
const (
	// boundWindow is the bound maxQuarantinedInWindow.
	boundWindow = "maxQuarantinedInWindow"
	// boundFleetSize is the number of the nodes, when maxQuarantinedInWindow is more.
	boundFleetSize = "fleetSize"
)

// fieldManager is the field manager of the writes of the ConfigMaps.
const fieldManager = "circuit-breaker"

// storeTimeout is the longest time of the read and the write of a ConfigMap under the write lock.
const storeTimeout = 10 * time.Second

// listPageSize is the number of Incidents of each page of the list of a load.
const listPageSize = 500

// The labels of a breaker: the PipelinePolicy, and the rule of the breaker.
const (
	// labelPolicy is the label of the PipelinePolicy of the rule of a breaker.
	labelPolicy = "policy"
	// labelBreaker is the label of the name of the rule of a breaker.
	labelBreaker = "breaker"
)

// matchStage names the matches of the breakers in the metrics of the rule sets.
const matchStage = "circuit-breaker"

// place is the place of a Node in the pool of a breaker.
type place int

// The places of a Node in a pool.
const (
	// absent is the place of no Node: before its add and after its delete.
	absent place = iota
	// outside is the place of a Node that the match of the pool does not select.
	outside
	// inside is the place of a Node of the pool.
	inside
	// unknown is the place of a Node on which the match of the pool fails.
	unknown
)
