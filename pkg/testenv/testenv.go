package testenv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// DefaultKubernetesVersion is the version of the envtest API server that Start uses when KUBEBUILDER_ASSETS is empty.
const DefaultKubernetesVersion = "1.37.0"

// The native PodGroups of Kubernetes, which the API server of envtest serves.
const (
	// nativePodGroupGate is the feature gate of the PodGroups and of the field schedulingGroup of a pod.
	nativePodGroupGate = "GenericWorkload"
	// nativePodGroupVersion is the API version of the PodGroups.
	nativePodGroupVersion = "scheduling.k8s.io/v1beta1"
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

	// env runs the API server and etcd.
	env *envtest.Environment
}

// Start starts an API server and etcd, and installs the CRDs of the chart of the repository: two directories above.
func Start() (*Environment, error) {
	_, file, _, ok := goruntime.Caller(0)
	if !ok {
		return nil, errors.New("failed to find the source file of package testenv")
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
