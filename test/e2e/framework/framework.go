// Package framework is the shared code of the end-to-end tests in test/e2e. It ports the helpers of the end-to-end
// tests of NVSentinel (tests/helpers).
//
// The tests run against the cluster of the development environment, after Tilt deployed it with E2E=1. The framework
// uses only the kubeconfig context kind-accelerator-health, whatever the current context is, as the Tiltfile does.
// E2E_KUBE_CONTEXT selects another context.
//
// The Incidents are in the CRD, or in MongoDB through the apiserver. In the mode mongodb, the Tiltfile runs two
// replicas of the apiserver. The framework finds the mode in the flags of the apiserver, and reads and writes the
// Incidents in the group of the mode. INCIDENTS_STORAGE can force the mode.
package framework

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

const (
	// DefaultContext is the kubeconfig context of the cluster of the development environment.
	DefaultContext = "kind-accelerator-health"

	// ContextEnv is the environment variable that selects another kubeconfig context.
	ContextEnv = "E2E_KUBE_CONTEXT"

	// Namespace is the namespace of the apiserver and of the controllers.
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

	// IncidentsEnv is the environment variable of the Tiltfile with the storage of the Incidents: crd or mongodb. It
	// forces the mode of the framework. With no value, the framework finds the mode in the flags of the apiserver.
	IncidentsEnv = "INCIDENTS_STORAGE"

	// APIServer is the Deployment of the apiserver, and APIService is its APIService.
	APIServer  = "apiserver"
	APIService = "v1alpha1.api.accelerator-health.node.x-k8s.io"

	// incidentsFlag is the flag of the controllers that read and write the Incidents in the apiserver.
	incidentsFlag = "--incidents-from-apiserver"

	// mongoDBFlag is the flag of the apiserver that selects the MongoDB mode, with the file of its connection string.
	mongoDBFlag = "--mongodb-uri-file="
)

// The Deployments of the controllers in the chart. Each runs the controller-manager with --controller.
const (
	Quarantine     = "quarantine"
	Drainer        = "drainer"
	Remediation    = "remediation"
	Revalidation   = "revalidation"
	Lifecycle      = "lifecycle"
	TTL            = "ttl"
	NodeConditions = "nodeconditions"
)

// Controllers are the Deployments that read the policies when they start.
var Controllers = []string{Quarantine, Drainer, Remediation, Revalidation, Lifecycle}

// incidentControllers are the Deployments of the controllers that read the Incidents, with incidentsFlag in the mode
// of the apiserver.
var incidentControllers = []string{Quarantine, Drainer, Remediation, Revalidation, TTL, NodeConditions}

// Framework has the clients of the cluster.
type Framework struct {
	// Config is the REST config of the context.
	Config *rest.Config

	// Client reads and writes the objects of the API types of Kubernetes and of this repository.
	Client client.Client

	// Clientset is the typed client of the API types of Kubernetes.
	Clientset kubernetes.Interface

	// Incidents sends incidents to the incident gRPC API of the apiserver.
	Incidents *IncidentClient

	// IncidentsFromAPIServer tells that the apiserver serves the Incidents from MongoDB, and that the controllers use
	// them there. Client then reads and writes the Incidents and the IncidentReports in the group of the apiserver.
	IncidentsFromAPIServer bool
}

// New connects to the cluster of the context of [ContextEnv], or of [DefaultContext]. The kubeconfig is the one of
// kubectl: $KUBECONFIG, or ~/.kube/config.
func New(ctx context.Context) (*Framework, error) {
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

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("create the clientset: %w", err)
	}

	fromAPIServer, err := incidentsFromAPIServer(ctx, clientset)
	if err != nil {
		return nil, err
	}

	// The scheme of the controllers: the types of Kubernetes and of this repository, with the Incidents in the group
	// of the mode.
	c, err := client.New(config, client.Options{Scheme: kubeclient.NewScheme(fromAPIServer)})
	if err != nil {
		return nil, fmt.Errorf("create the client: %w", err)
	}

	return &Framework{
		Config:                 config,
		Client:                 c,
		Clientset:              clientset,
		Incidents:              &IncidentClient{config: config, clientset: clientset},
		IncidentsFromAPIServer: fromAPIServer,
	}, nil
}

// incidentsFromAPIServer reports whether the controllers use the Incidents of the apiserver: its MongoDB mode.
// IncidentsEnv forces the answer. Else the answer is whether the apiserver has the flag mongoDBFlag. The Deployment of
// the apiserver answers also while the apiserver is not ready, unlike the discovery of its API group.
func incidentsFromAPIServer(ctx context.Context, clientset kubernetes.Interface) (bool, error) {
	switch mode := os.Getenv(IncidentsEnv); mode {
	case "crd":
		return false, nil
	case "mongodb":
		return true, nil
	case "":
	default:
		return false, fmt.Errorf("%s must be crd or mongodb, not %q", IncidentsEnv, mode)
	}

	apiserver, err := clientset.AppsV1().Deployments(Namespace).Get(ctx, APIServer, getOptions)
	if err != nil {
		return false, fmt.Errorf("read the Deployment %s/%s, to find where the Incidents are: %w; start the "+
			"environment with \"make e2e-env\", or set %s to crd or mongodb", Namespace, APIServer, err,
			IncidentsEnv)
	}

	return slices.ContainsFunc(apiserver.Spec.Template.Spec.Containers[0].Args, func(arg string) bool {
		return strings.HasPrefix(arg, mongoDBFlag)
	}), nil
}

// Setup connects to the cluster, and prepares it for the specs of a suite. Call it in BeforeSuite. It fails the suite
// when the cluster does not have what the tests need. It also fails when the cluster has policies that are not of the
// tests, because they change the results. It deletes the policies of an earlier run that stopped before its cleanup,
// and creates the KWOK nodes that are gone. Then it restarts the controllers and the apiserver, so that they start
// with no policy.
func Setup(ctx context.Context) *Framework {
	ginkgo.GinkgoHelper()

	f, err := New(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(f.Incidents.Close)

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

	gomega.Expect(f.RestartControllers(ctx, append(slices.Clone(Controllers), APIServer)...)).To(gomega.Succeed())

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

// Check returns an error when the cluster does not have what the tests need: the apiserver and the controllers of the
// chart, and KWOK. The controllers that read the Incidents must use the group of the mode. When the apiserver serves
// the Incidents, the tests also need an APIService that is Available.
func (f *Framework) Check(ctx context.Context) error {
	deployments := append([]string{APIServer, TTL, NodeConditions}, Controllers...)

	for _, name := range deployments {
		deployment, err := f.Clientset.AppsV1().Deployments(Namespace).Get(ctx, name, getOptions)
		if err != nil {
			return fmt.Errorf("the Deployment %s/%s of the chart: %w: start the environment with \"make e2e-env\"",
				Namespace, name, err)
		}

		if !slices.Contains(incidentControllers, name) {
			continue
		}

		if uses := slices.Contains(deployment.Spec.Template.Spec.Containers[0].Args, incidentsFlag); uses !=
			f.IncidentsFromAPIServer {
			return fmt.Errorf("the tests use the Incidents of the apiserver: %t, but %s has %s: %t. Deploy the "+
				"chart with the value apiserver.mongodb.enabled, or set %s",
				f.IncidentsFromAPIServer, name, incidentsFlag, uses, IncidentsEnv)
		}
	}

	if _, err := f.Clientset.AppsV1().Deployments(kwokNamespace).Get(ctx, kwokController, getOptions); err != nil {
		return fmt.Errorf("the KWOK controller: %w: start Tilt with E2E=1, or run \"make e2e-env\"", err)
	}

	if f.IncidentsFromAPIServer {
		return f.WaitForAPIService(ctx)
	}

	return nil
}

// WaitForAPIService waits until the kube-apiserver reaches the apiserver: the condition Available of its APIService
// is True.
func (f *Framework) WaitForAPIService(ctx context.Context) error {
	return f.poll(ctx, Timeout, func() (bool, error) {
		apiService := &unstructured.Unstructured{}
		apiService.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiregistration.k8s.io", Version: "v1",
			Kind: "APIService"})

		if err := f.Client.Get(ctx, client.ObjectKey{Name: APIService}, apiService); err != nil {
			return false, client.IgnoreNotFound(err)
		}

		conditions, _, err := unstructured.NestedSlice(apiService.Object, "status", "conditions")
		if err != nil {
			return false, err
		}

		for _, condition := range conditions {
			if fields, ok := condition.(map[string]any); ok && fields["type"] == "Available" {
				return fields["status"] == "True", nil
			}
		}

		return false, nil
	}, "the APIService %s is not Available", APIService)
}
