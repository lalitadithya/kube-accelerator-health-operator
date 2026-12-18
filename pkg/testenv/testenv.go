// Package testenv starts the Kubernetes API server for the tests of the controllers, with the CRDs of the chart. The
// envtest suites of the lifecycle-manager and of the janitor of NVSentinel do the same. The tests use only this API
// server, never a fake client.
//
// envtest runs no other component of a cluster. No scheduler binds a pod, and no kubelet runs or ends one. No garbage
// collector deletes the objects of a deleted owner, or removes the finalizer of a foreground deletion. A test does
// that work itself when it needs it.
package testenv

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// DefaultKubernetesVersion is the version of the envtest API server that Start uses when KUBEBUILDER_ASSETS is empty.
// It is the ENVTEST_K8S_VERSION of the Makefile.
const DefaultKubernetesVersion = "1.37.0"

// Environment is a running API server, with the clients of the tests.
type Environment struct {
	// Config is the configuration of a client of the API server.
	Config *rest.Config
	// Scheme has the built-in types and the types of the API of the pipeline.
	Scheme *apiruntime.Scheme
	// Client reads and writes the API server directly, with no cache.
	Client client.WithWatch
	// Clientset is the typed clientset of the built-in types.
	Clientset kubernetes.Interface

	env *envtest.Environment
}

// Start starts an API server and etcd, and installs the CRDs of the chart: the CRDs of the folder crds, and the CRDs of
// the CRD mode in the folder files/crds. It finds the binaries in KUBEBUILDER_ASSETS, which "make test" sets, or in
// the directory where setup-envtest installs DefaultKubernetesVersion.
func Start() (*Environment, error) {
	root, err := repositoryRoot()
	if err != nil {
		return nil, err
	}

	scheme := apiruntime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	chart := filepath.Join(root, "deploy", "kube-accelerator-health-operator")
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join(chart, "crds"), filepath.Join(chart, "files", "crds")},
		ErrorIfCRDPathMissing: true,
		Scheme:                scheme,
	}

	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		env.BinaryAssetsDirectory = defaultAssetsDirectory()
	}

	cfg, err := env.Start()
	if err != nil {
		return nil, fmt.Errorf("failed to start the API server of envtest (run the tests with \"make test\"): %w", err)
	}

	c, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("failed to create the client: %w", err), env.Stop())
	}

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("failed to create the clientset: %w", err), env.Stop())
	}

	return &Environment{Config: cfg, Scheme: scheme, Client: c, Clientset: clientset, env: env}, nil
}

// Stop stops the API server and etcd.
func (e *Environment) Stop() error {
	return e.env.Stop()
}

// AddUser adds a user with its own client certificate, in the groups, and returns the user. Its configuration connects
// to this API server, which authorizes it with RBAC. The specs of the apiserver, an aggregated API server, use such
// users: the apiserver authenticates and authorizes its clients with this API server.
func (e *Environment) AddUser(name string, groups ...string) (*envtest.AuthenticatedUser, error) {
	return e.env.AddUser(envtest.User{Name: name, Groups: groups}, e.Config)
}

// ManagerOptions returns the options of a manager of the controllers under test. It has no metrics server, no health
// probes and no leader election. It also skips the check of unique controller names, so several tests of a package
// can each run a manager with the same controllers.
func (e *Environment) ManagerOptions() ctrl.Options {
	return ctrl.Options{
		Scheme:                 e.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: ptr.To(true)},
	}
}

// ForegroundDeletingClient returns a client that does the work of the garbage collector after a foreground delete. It
// removes the finalizer of the foreground deletion, so the object goes.
// NVSentinel: lifecycle-manager/internal/controller/suite_test.go: BeforeSuite
func (e *Environment) ForegroundDeletingClient() client.WithWatch {
	return interceptor.NewClient(e.Client, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err := c.Delete(ctx, obj, opts...); err != nil {
				return err
			}

			deleteOpts := &client.DeleteOptions{}
			deleteOpts.ApplyOptions(opts)

			if deleteOpts.PropagationPolicy == nil ||
				*deleteOpts.PropagationPolicy != metav1.DeletePropagationForeground {
				return nil
			}

			current, ok := obj.DeepCopyObject().(client.Object)
			if !ok {
				return fmt.Errorf("%T is not a client.Object", obj)
			}

			if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
				return client.IgnoreNotFound(err)
			}

			current.SetFinalizers(nil)

			return client.IgnoreNotFound(c.Update(ctx, current))
		},
	})
}

// repositoryRoot returns the root of the repository: two directories above this file.
func repositoryRoot() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("failed to find the source file of package testenv")
	}

	return filepath.Join(filepath.Dir(file), "..", ".."), nil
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

	return filepath.Join(dataHome, "kubebuilder-envtest", "k8s",
		DefaultKubernetesVersion+"-"+runtime.GOOS+"-"+runtime.GOARCH)
}
