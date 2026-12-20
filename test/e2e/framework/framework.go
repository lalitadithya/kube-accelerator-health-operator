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

	// KWOKNodesEnv is the environment variable with the number of KWOK nodes, as in the Tiltfile.
	KWOKNodesEnv = "E2E_KWOK_NODES"

	// DefaultKWOKNodes is the default number of KWOK nodes.
	DefaultKWOKNodes = 10

	// breakerConfigMapPrefix is the prefix of the names of the ConfigMaps of the circuit breakers.
	breakerConfigMapPrefix = "circuit-breaker-"

	// IncidentsEnv is the environment variable of the Tiltfile with the storage of the Incidents: crd or mongodb.
	IncidentsEnv = "INCIDENTS_STORAGE"

	// APIServer is the Deployment of the apiserver.
	APIServer = "apiserver"

	// APIService is the APIService of the apiserver.
	APIService = "v1alpha1.api.accelerator-health.node.x-k8s.io"

	// incidentsFlag is the flag of the controllers that read and write the Incidents in the apiserver.
	incidentsFlag = "--incidents-from-apiserver"

	// mongoDBFlag is the flag of the apiserver that selects the MongoDB mode, with the file of its connection string.
	mongoDBFlag = "--mongodb-uri-file="
)

// ControllerManager is the Deployment of the controller-manager in the chart, and the name of its lease.
const ControllerManager = "controller-manager"

// The controllers of the controller-manager, as --controllers names them.
const (
	// Quarantine is the quarantine controller.
	Quarantine = "quarantine"
	// Drainer is the drain controller.
	Drainer = "drainer"
	// Remediation is the remediation controller.
	Remediation = "remediation"
	// Revalidation is the revalidation controller.
	Revalidation = "revalidation"
	// Lifecycle is the lifecycle controller.
	Lifecycle = "lifecycle"
	// TTL is the TTL controller of the Incidents.
	TTL = "ttl"
	// NodeConditions is the node condition controller.
	NodeConditions = "nodeconditions"
)

// Controllers are the controllers that read the policies when they start.
var Controllers = []string{Quarantine, Drainer, Remediation, Revalidation, Lifecycle}

// ServiceAccountOf returns the ServiceAccount of the controller name, which the chart creates.
func ServiceAccountOf(name string) string {
	return name + "-controller"
}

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

	// IncidentsFromAPIServer tells that the controllers use the Incidents that the apiserver serves from MongoDB.
	IncidentsFromAPIServer bool
}

// New connects to the cluster of the context of [ContextEnv], or of [DefaultContext], with the kubeconfig of kubectl.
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

// Setup connects to the cluster in BeforeSuite and prepares it for the specs of a suite, or fails the suite.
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

// deleteBreakerStates deletes the ConfigMaps of the circuit breakers: with no policy, they are of deleted policies.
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

// Check returns an error when the cluster lacks the apiserver, the controller-manager of the mode, KWOK or APIService.
func (f *Framework) Check(ctx context.Context) error {
	for _, name := range []string{APIServer, ControllerManager} {
		deployment, err := f.Clientset.AppsV1().Deployments(Namespace).Get(ctx, name, getOptions)
		if err != nil {
			return fmt.Errorf("the Deployment %s/%s of the chart: %w: start the environment with \"make e2e-env\"",
				Namespace, name, err)
		}

		if name != ControllerManager {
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

// WaitForAPIService waits until the condition Available of the APIService of the apiserver is True.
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
