// Package framework is the shared code of the end-to-end tests in test/e2e. It ports the helpers of the end-to-end
// tests of NVSentinel (tests/helpers).
//
// The tests run against the cluster of the development environment, after Tilt deployed it with E2E=1. The framework
// uses only the kubeconfig context kind-accelerator-health, whatever the current context is, as the Tiltfile does. The
// environment variable E2E_KUBE_CONTEXT selects another context.
package framework

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

const (
	// DefaultContext is the kubeconfig context of the cluster of the development environment.
	DefaultContext = "kind-accelerator-health"

	// ContextEnv is the environment variable that selects another kubeconfig context.
	ContextEnv = "E2E_KUBE_CONTEXT"

	// Namespace is the namespace of the router and of the controllers.
	Namespace = "kube-accelerator-health-operator"

	// FieldOwner is the field manager of the writes of the tests.
	FieldOwner = "e2e"

	// Timeout is the longest wait for a result.
	// NVSentinel: tests/helpers/kube.go: EventuallyWaitTimeout
	Timeout = 10 * time.Minute

	// Interval is the time between two checks of a wait.
	// NVSentinel: tests/helpers/kube.go: WaitInterval
	Interval = 2 * time.Second

	// NeverTimeout is the time that a check waits for a result that must not occur.
	// NVSentinel: tests/helpers/kube.go: NeverWaitTimeout
	NeverTimeout = 15 * time.Second

	// KWOKNodesEnv is the environment variable with the number of KWOK nodes, as in the Tiltfile. The default is
	// [DefaultKWOKNodes].
	KWOKNodesEnv = "E2E_KWOK_NODES"

	// DefaultKWOKNodes is the default number of KWOK nodes.
	DefaultKWOKNodes = 10

	// breakerConfigMapPrefix is the prefix of the names of the ConfigMaps of the circuit breakers.
	breakerConfigMapPrefix = "circuit-breaker-"
)

// The Deployments of the chart.
const (
	Router       = "router"
	Quarantine   = "quarantine"
	Drainer      = "drainer"
	Remediation  = "remediation"
	Revalidation = "revalidation"
	Lifecycle    = "lifecycle"
)

// Controllers are the Deployments that read the policies when they start.
var Controllers = []string{Quarantine, Drainer, Remediation, Revalidation, Lifecycle}

// Framework has the clients of the cluster.
type Framework struct {
	// Config is the REST config of the context.
	Config *rest.Config

	// Client reads and writes the objects of the API types of Kubernetes and of this repository.
	Client client.Client

	// Clientset is the typed client of the API types of Kubernetes.
	Clientset kubernetes.Interface

	// Router sends incidents to the router.
	Router *RouterClient
}

// New connects to the cluster of the context of [ContextEnv], or of [DefaultContext]. The kubeconfig is the one of
// kubectl: $KUBECONFIG, or ~/.kube/config.
func New() (*Framework, error) {
	name := os.Getenv(ContextEnv)
	if name == "" {
		name = DefaultContext
	}

	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(),
		&clientcmd.ConfigOverrides{CurrentContext: name})

	raw, err := loader.RawConfig()
	if err != nil {
		return nil, fmt.Errorf("read the kubeconfig: %w", err)
	}

	if _, ok := raw.Contexts[name]; !ok {
		return nil, fmt.Errorf("the kubeconfig has no context %s: run \"make e2e-env\", or set %s", name, ContextEnv)
	}

	config, err := loader.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load the context %s: %w", name, err)
	}

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add the Kubernetes types to the scheme: %w", err)
	}

	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add the types of this repository to the scheme: %w", err)
	}

	c, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("create the client: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("create the clientset: %w", err)
	}

	return &Framework{
		Config:    config,
		Client:    c,
		Clientset: clientset,
		Router:    &RouterClient{config: config, clientset: clientset},
	}, nil
}

// Setup connects to the cluster, and prepares it for the specs of a suite. Call it in BeforeSuite. It fails the suite
// when the cluster does not have what the tests need. It also fails when the cluster has policies that are not of the
// tests, because they change the results. It deletes the policies of an earlier run that stopped before its cleanup,
// and creates the KWOK nodes that are gone. Then it restarts the controllers, so that they start with no policy.
func Setup(ctx context.Context) *Framework {
	ginkgo.GinkgoHelper()

	f, err := New()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(f.Router.Close)

	gomega.Expect(f.Check(ctx)).To(gomega.Succeed())

	foreign, err := f.Policies(ctx, false)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(foreign).To(gomega.BeEmpty(), "The cluster has policies that are not of the tests. Delete them, "+
		"for example the policies of the demo: kubectl delete -f examples/")

	gomega.Expect(f.DeleteTestPolicies(ctx)).To(gomega.Succeed())
	gomega.Expect(f.deleteBreakerStates(ctx)).To(gomega.Succeed())

	count := DefaultKWOKNodes
	if value := os.Getenv(KWOKNodesEnv); value != "" {
		count, err = strconv.Atoi(value)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "%s is not a number", KWOKNodesEnv)
	}

	_, err = f.EnsureKWOKNodes(ctx, count)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Expect(f.RestartControllers(ctx, Controllers...)).To(gomega.Succeed())

	return f
}

// deleteBreakerStates deletes the ConfigMaps of the circuit breakers. With no policy left, each of them is the state of
// the breaker of a deleted policy. A ConfigMap of a TRIPPED breaker of an earlier run would trip the breaker of a new
// policy with the same name.
func (f *Framework) deleteBreakerStates(ctx context.Context) error {
	configMaps, err := f.Clientset.CoreV1().ConfigMaps(Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list the ConfigMaps of the circuit breakers: %w", err)
	}

	for _, configMap := range configMaps.Items {
		if !strings.HasPrefix(configMap.Name, breakerConfigMapPrefix) {
			continue
		}

		err := f.Clientset.CoreV1().ConfigMaps(Namespace).Delete(ctx, configMap.Name, metav1.DeleteOptions{})
		if client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete the ConfigMap %s: %w", configMap.Name, err)
		}
	}

	return nil
}

// Check returns an error when the cluster does not have what the tests need: the controllers of the chart, and KWOK.
func (f *Framework) Check(ctx context.Context) error {
	for _, name := range append([]string{Router}, Controllers...) {
		if _, err := f.Clientset.AppsV1().Deployments(Namespace).Get(ctx, name, getOptions); err != nil {
			return fmt.Errorf("the Deployment %s/%s of the chart: %w: start the environment with \"make e2e-env\"",
				Namespace, name, err)
		}
	}

	if _, err := f.Clientset.AppsV1().Deployments(kwokNamespace).Get(ctx, kwokController, getOptions); err != nil {
		return fmt.Errorf("the KWOK controller: %w: start Tilt with E2E=1, or run \"make e2e-env\"", err)
	}

	return nil
}
