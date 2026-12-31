package evaluator

import (
	"time"

	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// NodeDrainEvaluator decides the drain of a node, and gives the next step of a drain that runs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: NodeDrainEvaluator
type NodeDrainEvaluator struct {
	// reader reads the pods of the node and their ResourceClaims from the cache.
	reader client.Reader
	// clientset force-deletes the overdue pods of the mode Evict.
	clientset kubernetes.Interface
	// kinds are the device kinds of the node-agent, which a partial drain reads.
	kinds incidentv1alpha1.DeviceKinds
	// policies are the PipelinePolicies that decide a drain.
	policies *pipelinepolicy.Policies
	// evictionTimeout is the grace period of an eviction, and the time after it until a forced deletion.
	// NVSentinel: node-drainer/pkg/config/config.go: TomlConfig.EvictionTimeoutInSeconds
	evictionTimeout time.Duration
	// notReadyTimeout is the time after which a drain of the whole node ignores a pod that is not ready.
	// NVSentinel: node-drainer/pkg/config/config.go: TomlConfig.NotReadyTimeoutMinutes
	notReadyTimeout time.Duration
	// testNamespace is the namespace of the test objects of the ValidationRequests, whose labelled pods the drain leaves.
	testNamespace string
}
