package framework

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// ServiceAccountOf returns the ServiceAccount of the controller name, which the chart creates.
func ServiceAccountOf(name string) string {
	return name + "-controller"
}

// Framework has the clients of the cluster.
type Framework struct {
	// Config is the REST config of the context.
	Config *rest.Config

	// Client reads and writes the objects of the API types of Kubernetes and of this repository: see [retryClient].
	Client client.Client

	// ReportsClient reads and writes the IncidentReports, in the API group that serves them.
	ReportsClient client.Client

	// Clientset is the typed client of the API types of Kubernetes.
	Clientset kubernetes.Interface

	// Incidents sends incidents to the incident gRPC API of the apiserver.
	Incidents *IncidentClient

	// IncidentsFromAPIServer tells that the controllers use the Incidents that the apiserver serves from its database.
	IncidentsFromAPIServer bool

	// ReportsFromAPIServer tells that the apiserver serves the IncidentReports from its database.
	ReportsFromAPIServer bool
}

// DatabaseAPI reports whether the apiserver serves a resource of its database through its APIService.
func (f *Framework) DatabaseAPI() bool {
	return f.IncidentsFromAPIServer || f.ReportsFromAPIServer
}

// New connects to the cluster of the context of [ContextEnv], or of [DefaultContext], with the kubeconfig of kubectl.
func New(ctx context.Context) (*Framework, error) {
	contextName := os.Getenv(ContextEnv)
	if contextName == "" {
		contextName = DefaultContext
	}

	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{CurrentContext: contextName}
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)

	rawConfig, err := loader.RawConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to read the kubeconfig: %w", err)
	}

	if _, ok := rawConfig.Contexts[contextName]; !ok {
		return nil, fmt.Errorf("the kubeconfig has no context %s", contextName)
	}

	config, err := loader.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load the context %s: %w", contextName, err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	incidentsFromAPIServer, reportsFromAPIServer, err := storages(ctx, clientset)
	if err != nil {
		return nil, fmt.Errorf("failed to find the storages of the Incidents and the IncidentReports: %w", err)
	}

	kubeClient, err := client.New(config, client.Options{Scheme: kubeclient.NewScheme(incidentsFromAPIServer)})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client: %w", err)
	}

	reportsClient, err := client.New(config, client.Options{Scheme: kubeclient.NewScheme(reportsFromAPIServer)})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the IncidentReports: %w", err)
	}

	return &Framework{
		Config:                 config,
		Client:                 retryClient{Client: kubeClient},
		ReportsClient:          reportsClient,
		Clientset:              clientset,
		Incidents:              &IncidentClient{config: config, clientset: clientset},
		IncidentsFromAPIServer: incidentsFromAPIServer,
		ReportsFromAPIServer:   reportsFromAPIServer,
	}, nil
}

// storages reports whether the apiserver serves the Incidents and the IncidentReports from its database.
func storages(ctx context.Context, clientset kubernetes.Interface) (bool, bool, error) {
	incidentsMode, historyMode := os.Getenv(IncidentsEnv), os.Getenv(HistoryEnv)

	modeSet := incidentsMode != "" || historyMode != ""
	if modeSet {
		if incidentsMode == "" {
			incidentsMode = "crd"
		}

		if historyMode == "" {
			historyMode = incidentsMode
		}

		incidents, incidentsErr := inDatabase(IncidentsEnv, incidentsMode, []string{"mongodb"})
		reports, reportsErr := inDatabase(HistoryEnv, historyMode, []string{"mongodb", "postgresql"})

		return incidents, reports, errors.Join(incidentsErr, reportsErr)
	}

	apiserver, err := clientset.AppsV1().
		Deployments(sharedtypes.ReleaseNamespace).
		Get(ctx, APIServer, getOptions)
	if err != nil {
		return false, false, fmt.Errorf(
			"failed to read the Deployment %s/%s: %w",
			sharedtypes.ReleaseNamespace,
			APIServer,
			err,
		)
	}

	args := apiserver.Spec.Template.Spec.Containers[0].Args

	return slices.Contains(args, incidentsDatabaseFlag), slices.Contains(args, historyDatabaseFlag), nil
}

// inDatabase reports whether the mode of the variable name is one of databases, and fails for a mode that is not crd.
func inDatabase(name, mode string, databases []string) (bool, error) {
	if mode == "crd" {
		return false, nil
	}

	if slices.Contains(databases, mode) {
		return true, nil
	}

	return false, fmt.Errorf(
		"%s must be one of crd, %s, not %q: %w",
		name,
		strings.Join(databases, ", "),
		mode,
		sharederrors.ErrInvalid,
	)
}

// Setup connects to the cluster in BeforeSuite and prepares it for the policies of a suite, or fails the suite.
func Setup(ctx context.Context) *Framework {
	ginkgo.GinkgoHelper()

	framework, err := New(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), EnvironmentHint)
	ginkgo.DeferCleanup(framework.Incidents.Close)

	gomega.Expect(framework.Check(ctx)).To(gomega.Succeed(), EnvironmentHint)

	foreign, err := framework.otherPolicies(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(foreign).To(gomega.BeEmpty(), "The cluster has policies that are not of the tests. Delete them, "+
		"for example the policy of the demo: kubectl delete -f examples/pipelinepolicy.yaml")

	gomega.Expect(framework.DeleteTestPolicies(ctx)).To(gomega.Succeed())
	gomega.Expect(framework.deleteBreakerStates(ctx)).To(gomega.Succeed())

	count := DefaultKWOKNodes
	if value := os.Getenv(KWOKNodesEnv); value != "" {
		count, err = strconv.Atoi(value)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "%s is not a number", KWOKNodesEnv)
	}

	gomega.Expect(framework.EnsureKWOKNodes(ctx, count)).To(gomega.Succeed())

	gomega.Eventually(ctx, framework.kwokSystemPods).
		WithTimeout(kwokPodsTimeout).
		WithPolling(Interval).
		Should(gomega.HaveEach(corev1.PodRunning), "KWOK runs no pod: a kube-system pod on a KWOK node is not Running")

	return framework
}

// ControllerManagerFlag returns the value of the flag of the Deployment of the controller-manager, or an error.
func (f *Framework) ControllerManagerFlag(ctx context.Context, flag string) (string, error) {
	manager, err := f.Clientset.AppsV1().
		Deployments(sharedtypes.ReleaseNamespace).
		Get(ctx, ControllerManager, getOptions)
	if err != nil {
		return "", fmt.Errorf("failed to read the Deployment %s/%s: %w", sharedtypes.ReleaseNamespace, ControllerManager, err)
	}

	for _, arg := range manager.Spec.Template.Spec.Containers[0].Args {
		if value, ok := strings.CutPrefix(arg, flag+"="); ok {
			return value, nil
		}
	}

	return "", fmt.Errorf("the Deployment %s/%s has no flag %s", sharedtypes.ReleaseNamespace, ControllerManager, flag)
}

// deleteBreakerStates deletes the ConfigMaps of the circuit breakers: with no policy, they are of deleted policies.
func (f *Framework) deleteBreakerStates(ctx context.Context) error {
	configMapClient := f.Clientset.CoreV1().ConfigMaps(sharedtypes.ReleaseNamespace)

	listOptions := metav1.ListOptions{
		LabelSelector: incidentv1alpha1.CircuitBreakerLabel + "=" + incidentv1alpha1.CircuitBreakerLabelValue,
	}

	configMaps, err := configMapClient.List(ctx, listOptions)
	if err != nil {
		return fmt.Errorf("failed to list the ConfigMaps of the circuit breakers: %w", err)
	}

	for _, configMap := range configMaps.Items {
		err := retryTransient(func() error {
			return configMapClient.Delete(ctx, configMap.Name, metav1.DeleteOptions{})
		})
		if client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete the ConfigMap %s: %w", configMap.Name, err)
		}
	}

	return nil
}

// Check returns an error when it finds no APIServer, ControllerManager of the mode, KWOK, AgentPod or APIService.
func (f *Framework) Check(ctx context.Context) error {
	deploymentClient := f.Clientset.AppsV1().Deployments(sharedtypes.ReleaseNamespace)

	if _, err := deploymentClient.Get(ctx, APIServer, getOptions); err != nil {
		return fmt.Errorf("failed to read the Deployment %s/%s: %w", sharedtypes.ReleaseNamespace, APIServer, err)
	}

	manager, err := deploymentClient.Get(ctx, ControllerManager, getOptions)
	if err != nil {
		return fmt.Errorf("failed to read the Deployment %s/%s: %w", sharedtypes.ReleaseNamespace, ControllerManager, err)
	}

	usesAPIServer := false

	for _, arg := range manager.Spec.Template.Spec.Containers[0].Args {
		usesAPIServer = usesAPIServer || strings.HasPrefix(arg, apiServerURLFlag)
	}

	if usesAPIServer != f.IncidentsFromAPIServer {
		return fmt.Errorf(
			"the Deployment %s has %s: %t, the tests need %t",
			ControllerManager,
			apiServerURLFlag,
			usesAPIServer,
			f.IncidentsFromAPIServer,
		)
	}

	_, err = f.Clientset.AppsV1().
		Deployments(kwokNamespace).
		Get(ctx, kwokController, getOptions)
	if err != nil {
		return fmt.Errorf("failed to read the Deployment %s/%s of KWOK: %w", kwokNamespace, kwokController, err)
	}

	_, err = f.Clientset.CoreV1().
		Pods(sharedtypes.ReleaseNamespace).
		Get(ctx, AgentPod, getOptions)
	if err != nil {
		return fmt.Errorf("failed to read the pod %s/%s of the reports: %w", sharedtypes.ReleaseNamespace, AgentPod, err)
	}

	if !f.DatabaseAPI() {
		return nil
	}

	if err := f.WaitForAPIService(ctx); err != nil {
		return fmt.Errorf("failed to check the APIService: %w", err)
	}

	return nil
}

// WaitForAPIService waits until the condition Available of the APIService of the apiserver is True.
func (f *Framework) WaitForAPIService(ctx context.Context) error {
	return poll(
		ctx,
		func(ctx context.Context) (bool, error) {
			apiService := &unstructured.Unstructured{}
			apiService.SetGroupVersionKind(schema.GroupVersionKind{
				Group:   "apiregistration.k8s.io",
				Version: "v1",
				Kind:    "APIService",
			})

			if err := f.Client.Get(ctx, client.ObjectKey{Name: APIService}, apiService); err != nil {
				return false, client.IgnoreNotFound(err)
			}

			conditions, _, err := unstructured.NestedSlice(apiService.Object, "status", "conditions")
			if err != nil {
				return false, fmt.Errorf("failed to read the conditions of the APIService: %w", err)
			}

			for _, condition := range conditions {
				if fields, ok := condition.(map[string]any); ok && fields["type"] == "Available" {
					return fields["status"] == "True", nil
				}
			}

			return false, nil
		},
		"wait until the APIService %s is Available",
		APIService,
	)
}
