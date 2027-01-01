package app

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	componenttracing "k8s.io/component-base/tracing"
	"k8s.io/controller-manager/pkg/clientbuilder"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// gracefulShutdownTimeout is the longest wait for the reconciles in flight at shutdown.
const gracefulShutdownTimeout = 20 * time.Second

// serviceName is the name of the process in its logs and its traces.
const serviceName = "controller-manager"

// Config is the configuration of the controller-manager: its controllers and its manager.
type Config struct {
	// Controllers are the controllers that run, in the order of the pipeline.
	Controllers []*RunningController

	// Manager runs the controllers, the shared cache, the endpoints and the leader election.
	Manager ctrl.Manager

	// Informers are the objects of the informers of the shared cache that exist before the start of Manager.
	Informers []client.Object

	// TracerProvider records the spans of the reconciles, and starts the traces of the batches of new nodes.
	TracerProvider componenttracing.TracerProvider

	// ClientTracerProvider records the spans of the API calls in a sampled trace.
	ClientTracerProvider componenttracing.TracerProvider
}

// RunningController is a controller of the process, with the manager as the controller sees it.
type RunningController struct {
	// Name is the name of the controller.
	Name string

	// Setup registers the reconcilers of the controller: what its constructor returns.
	Setup ControllerSetup

	// Manager is the manager as the controller sees it: the shared cache, and the clients of the controller.
	Manager ctrl.Manager

	// StopEvents stops the recorder of the Events of the controller after the manager.
	StopEvents func()
}

// controllerSettings are the settings of the client and of the reconcilers of one controller.
type controllerSettings struct {
	// client is the rate limit of the client of the controller.
	client config.ClientConfiguration
	// concurrentReconciles is the number of reconciles that each reconciler of the controller runs at the same time.
	concurrentReconciles int
	// fieldManager is the field manager of the writes of the controller.
	fieldManager string
}

// managerClients are the clients of the manager: the cache, the PipelinePolicies, the leader election and the tokens.
type managerClients struct {
	// config is the configuration of the client of the manager.
	config *rest.Config
	// route sends the requests of the API group of the apiserver straight to it, or is nil for custom resources.
	route *kubeclient.APIGroupRoute
	// mapper is the REST mapper of the manager and of the controllers.
	mapper meta.RESTMapper
	// clientset is the typed client of the manager.
	clientset kubernetes.Interface
	// apiReader reads the PipelinePolicies from the API server once, when the process starts.
	apiReader client.Reader
}

// sharedClients are what the clients of all the controllers share.
type sharedClients struct {
	// builder gives the configuration of the client of each controller.
	builder clientbuilder.ControllerClientBuilder
	// tracerProvider records the spans of the API calls.
	tracerProvider componenttracing.TracerProvider
	// scheme is the scheme of the clients.
	scheme *runtime.Scheme
	// mapper is the REST mapper of the clients.
	mapper meta.RESTMapper
	// route sends the requests of the API group of the apiserver straight to it, or is nil for custom resources.
	route *kubeclient.APIGroupRoute
}

// ControllerContext is what the constructor of a controller gets.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: ControllerContext
type ControllerContext struct {
	// Options are the options of the process, with the configuration of each controller.
	Options options.CompletedOptions

	// Clientset is the typed client of the controller.
	Clientset kubernetes.Interface

	// Policies are the PipelinePolicies that the manager read once, when the process started.
	Policies *pipelinepolicy.Policies

	// LifecyclePolicies are the LifecyclePolicies that the manager read once, when the process started.
	LifecyclePolicies *lifecyclepolicy.Policies

	// DeviceKinds are the device kinds of the node-agent, which the manager read when the process started.
	DeviceKinds incidentv1alpha1.DeviceKinds

	// ValidationTests are the Tests as the validation controller runs them, with the kinds that the API server serves.
	ValidationTests *validationtests.Tests

	// ReadinessCriteria are the readiness criteria of the new nodes, which the manager read from their file at the start.
	ReadinessCriteria *readiness.Criteria
}

// ControllerSetup registers the reconcilers of a controller with mgr, the manager as the controller sees it.
type ControllerSetup func(ctx context.Context, mgr ctrl.Manager) error

// ControllerConstructor reads what a controller needs at its start, such as its policies, and returns its setup.
// Kubernetes: cmd/kube-controller-manager/app/controller_descriptor.go: ControllerConstructor
type ControllerConstructor func(ctx context.Context, controllerContext ControllerContext) (ControllerSetup, error)

// tracerShutdownTimeout is the longest wait for the export of the last spans at the end of the process.
const tracerShutdownTimeout = 5 * time.Second
