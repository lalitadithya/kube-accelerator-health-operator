package breaker

// NVSentinel: fault-quarantine/pkg/breaker/types.go

import (
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// State is the state of a circuit breaker.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: State
type State string

// The states of a breaker.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: StateClosed
const (
	// StateClosed is the state of a breaker that lets the quarantines of its policy start.
	StateClosed State = "CLOSED"
	// StateTripped is the state of a breaker that stops the new quarantines of its policy until a reset.
	StateTripped State = "TRIPPED"
)

// The label of the ConfigMap of the breakers of a policy, which has the name of the policy.
const (
	// ConfigMapLabel is the label of each ConfigMap of the breakers, with ConfigMapLabelValue.
	ConfigMapLabel = "accelerator-health.node.x-k8s.io/circuit-breaker"
	// ConfigMapLabelValue is the value of ConfigMapLabel.
	ConfigMapLabelValue = "true"
)

// WaitMessage is the message of the condition of a stage that waits for a circuit breaker of its policy.
const WaitMessage = "Waiting for a circuit breaker"

// StateKey returns <rule>.state, the key of the state of the breaker of the rule in the ConfigMap of its policy.
func StateKey(rule string) string {
	return rule + ".state"
}

// Config is the input of a load: the policies, and the clients of their ConfigMaps, of the Incidents and of the Nodes.
type Config struct {
	// Policies are the PipelinePolicies that the process read at its start.
	Policies *pipelinepolicy.Policies

	// ConfigMaps reads and writes the ConfigMaps of the policies, in the namespace of the release.
	ConfigMaps typedcorev1.ConfigMapInterface

	// APIReader lists the Incidents from the API server.
	APIReader client.Reader

	// Cache has the informer of the Nodes, which counts the Nodes of the pool of each breaker.
	Cache ctrlcache.Cache
}

// breakers is the state of the package: the circuit breakers of each policy, and the clients of the admissions.
type breakers struct {
	// policies are the breakers of each policy with a circuit breaker, by the name of the policy.
	policies map[string]*policyBreakers

	// guards are the guards of the rules of these policies, by the name of the rule as policy/rule.
	guards map[string]guard

	// configMaps reads and writes the ConfigMaps of the policies.
	configMaps typedcorev1.ConfigMapInterface
}

// guard is a rule of a policy with circuit breakers: the breakers of the policy, and the breaker of the rule or nil.
type guard struct {
	// policyBreakers are the breakers of the policy of the rule: a trip of one of them pauses the policy.
	policyBreakers *policyBreakers

	// breaker is the breaker of the rule, or nil for a rule with no enabled circuit breaker.
	breaker *slidingWindowBreaker
}

// policyBreakers are the circuit breakers of the rules of one PipelinePolicy.
type policyBreakers struct {
	// policy is the name of the policy and of its ConfigMap.
	policy string

	// uid is the UID of the ConfigMap that the load read.
	uid types.UID

	// breakers are the breakers of the rules of the policy, in the order of the rules.
	breakers []*slidingWindowBreaker
}

// slidingWindowBreaker is the circuit breaker of a rule: its bounds, its window of 1-second buckets, and its state.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: slidingWindowBreaker
type slidingWindowBreaker struct {
	// policy is the name of the policy of the rule, for the metric labels.
	policy string

	// rule is the name of the rule in its policy, which names the breaker in its ConfigMap, the logs and the metrics.
	rule string

	// circuitBreaker is the circuit breaker of the rule: its window and its bounds.
	circuitBreaker incidentv1alpha1.CircuitBreaker

	// pool counts the Nodes that the rule can quarantine. The handler of the Node informer changes it with no lock.
	pool *pool

	// quarantined are the quarantined slots: the nodes of the pool whose quarantine holds or has a reservation.
	quarantined sets.Set[string]

	// bucketSize is the duration of a bucket: one second.
	bucketSize time.Duration

	// buckets counts the cordons of each bucket, from the oldest to the newest; empty with no maxQuarantinedInWindow.
	buckets []int

	// startTime is the start of the newest bucket after the last slide, in whole seconds.
	startTime time.Time

	// nodeToIndex gives the bucket of the last cordon of each node, so the window counts each node once.
	nodeToIndex map[string]int

	// indexToNodes gives the nodes of each bucket.
	indexToNodes map[int]map[string]bool

	// state is CLOSED or TRIPPED.
	state State

	// storedState is the state that the ConfigMap had at the last read or write of the package, or empty for none.
	storedState State
}
