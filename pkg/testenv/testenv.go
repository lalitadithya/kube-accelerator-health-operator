package testenv

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/controller-manager/pkg/clientbuilder"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// Environment is a running API server, with the clients of the tests.
type Environment struct {
	// Config is the configuration of a client of the API server.
	Config *rest.Config
	// Scheme has the built-in types and the types of the API of the pipeline.
	Scheme *runtime.Scheme
	// Client reads and writes the API server directly, with no cache.
	Client client.WithWatch
	// Clientset is the typed clientset of the built-in types.
	Clientset kubernetes.Interface
	// ManagerConfig is the configuration of the ServiceAccount of the controller-manager, after InstallRBAC.
	ManagerConfig *rest.Config

	// env runs the API server and etcd.
	env *envtest.Environment
	// chart is the folder of the chart of the repository.
	chart string
	// controllerClients gives the configuration of the ServiceAccount of each controller, after InstallRBAC.
	controllerClients clientbuilder.ControllerClientBuilder
}

// Start starts an API server and etcd, and installs the CRDs of the chart of the repository: two directories above.
func Start() (*Environment, error) {
	_, file, _, ok := goruntime.Caller(0)
	if !ok {
		return nil, fmt.Errorf("failed to find the source file of package testenv: %w", sharederrors.ErrNotFound)
	}

	root := filepath.Join(filepath.Dir(file), "..", "..")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(incidentv1alpha1.AddToScheme(scheme))

	chart := filepath.Join(root, "deploy", "kube-accelerator-health-operator")
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join(chart, "crds"), filepath.Join(chart, "files", "crds")},
		ErrorIfCRDPathMissing: true,
		Scheme:                scheme,
	}

	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		env.BinaryAssetsDirectory = defaultAssetsDirectory()
	}

	env.ControlPlane.GetAPIServer().
		Configure().
		Append("feature-gates", nativePodGroupGate+"=true").
		Append("runtime-config", nativePodGroupVersion+"=true")

	config, err := env.Start()
	if err != nil {
		return nil, fmt.Errorf("failed to start the API server of envtest: %w", err)
	}

	environment := &Environment{
		Config: config,
		Scheme: scheme,
		env:    env,
		chart:  chart,
	}

	if environment.Client, err = client.NewWithWatch(config, client.Options{Scheme: scheme}); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to create the client: %w", err), environment.Stop())
	}

	if environment.Clientset, err = kubernetes.NewForConfig(config); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to create the clientset: %w", err), environment.Stop())
	}

	return environment, nil
}

// Stop stops the API server and etcd.
func (e *Environment) Stop() error {
	if err := e.env.Stop(); err != nil {
		return fmt.Errorf("failed to stop the API server: %w", err)
	}

	return nil
}

// AddUser adds a user in the groups with its own client certificate, and returns the user, which RBAC authorizes.
func (e *Environment) AddUser(name string, groups ...string) (*envtest.AuthenticatedUser, error) {
	user, err := e.env.AddUser(envtest.User{Name: name, Groups: groups}, e.Config)
	if err != nil {
		return nil, fmt.Errorf("failed to add user %s: %w", name, err)
	}

	return user, nil
}

// EventReasons returns the reasons of the Events of eventType on the object name of namespace.
func (e *Environment) EventReasons(ctx context.Context, namespace, name, eventType string) ([]string, error) {
	events := &corev1.EventList{}

	err := e.Client.List(
		ctx,
		events,
		client.InNamespace(namespace),
		client.MatchingFields{"involvedObject.name": name, "type": eventType},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list the Events of %s: %w", name, err)
	}

	reasons := make([]string, 0, len(events.Items))
	for _, event := range events.Items {
		reasons = append(reasons, event.Reason)
	}

	return reasons, nil
}

// ManagerOptions returns the options of a manager of the controllers under test.
func (e *Environment) ManagerOptions() ctrl.Options {
	return ctrl.Options{
		Scheme:                 e.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
	}
}

// defaultAssetsDirectory returns the directory where setup-envtest installs the binaries of DefaultKubernetesVersion.
func defaultAssetsDirectory() string {
	dataHome := os.Getenv("XDG_DATA_HOME")
	if dataHome == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return ""
		}

		dataHome = filepath.Join(home, ".local", "share")
	}

	return filepath.Join(
		dataHome,
		"kubebuilder-envtest",
		"k8s",
		DefaultKubernetesVersion+"-"+goruntime.GOOS+"-"+goruntime.GOARCH,
	)
}
