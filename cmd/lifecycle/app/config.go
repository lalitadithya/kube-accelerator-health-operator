package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	certutil "k8s.io/client-go/util/cert"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/lifecycle/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/validation"
)

// gracefulShutdownTimeout is the longest wait for the reconciles in flight at
// shutdown. The termination grace period of the pod must be longer.
const gracefulShutdownTimeout = 20 * time.Second

// Config is the configuration of the lifecycle controller.
type Config struct {
	Options options.CompletedOptions

	// Manager runs the controllers, the webhook server, the metrics and
	// health endpoints, and the leader election.
	Manager ctrl.Manager

	// WebhookServer serves the admission webhooks. It is nil when
	// --webhook-bind-address is 0.
	WebhookServer webhook.Server

	// Tests are the ValidationTests, which the lifecycle controller reads
	// once, when it starts.
	Tests *validation.Tests

	// TestCache holds the resources of the validation tests, in the namespace
	// of the tests only.
	TestCache cache.Cache
}

type completedConfig struct {
	Options options.CompletedOptions

	Manager ctrl.Manager

	WebhookServer webhook.Server

	Tests *validation.Tests

	TestCache cache.Cache
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig
	// comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value.
func (c *Config) Complete() (CompletedConfig, error) {
	return CompletedConfig{&completedConfig{
		Options: c.Options,

		Manager: c.Manager,

		WebhookServer: c.WebhookServer,

		Tests: c.Tests,

		TestCache: c.TestCache,
	}}, nil
}

// NewConfig creates the resources of the lifecycle controller, but runs none
// of them. They are the manager, with its client, its cache and its endpoints,
// the webhook server, and the cache of the resources of the tests. It reads the
// ValidationTests once. It fails when a test is not correct, so that the
// controller does not start with a test that it cannot read.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig = rest.AddUserAgent(restConfig, "lifecycle")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	var (
		webhookServer webhook.Server
		certWatcher   *certwatcher.CertWatcher
	)

	if opts.WebhookServing.Enabled() {
		if webhookServer, certWatcher, err = newWebhookServer(opts.WebhookServing); err != nil {
			return nil, err
		}
	}

	mgr, err := newManager(restConfig, scheme, opts, webhookServer, certWatcher)
	if err != nil {
		return nil, err
	}

	// The validation controller creates the resources of the tests in one
	// namespace, so their informers watch only that namespace. They have a
	// cache of their own. The cache of the manager watches the pods of all
	// namespaces, but with only the fields that the gang controller reads.
	testCache, err := cache.New(restConfig, cache.Options{
		HTTPClient:        mgr.GetHTTPClient(),
		Scheme:            scheme,
		Mapper:            mgr.GetRESTMapper(),
		DefaultNamespaces: map[string]cache.Config{opts.TestNamespace: {}},
		DefaultTransform:  cache.TransformStripManagedFields(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the cache of the test resources: %w", err)
	}

	if err := mgr.Add(testCache); err != nil {
		return nil, fmt.Errorf("failed to add the cache of the test resources: %w", err)
	}

	tests, err := validation.LoadTests(ctx, mgr.GetAPIReader(), mgr.GetRESTMapper())
	if err != nil {
		return nil, err
	}

	return &Config{
		Options:       opts,
		Manager:       mgr,
		WebhookServer: webhookServer,
		Tests:         tests,
		TestCache:     testCache,
	}, nil
}

// newManager creates the manager and its health and readiness checks. With a
// webhook server, it also adds the watcher of the certificate, when there is
// one, and the readiness check of the webhook server.
func newManager(restConfig *rest.Config, scheme *runtime.Scheme, opts options.CompletedOptions,
	webhookServer webhook.Server, certWatcher *certwatcher.CertWatcher) (ctrl.Manager, error) {
	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme: scheme,
		// Only the API server reads the managed fields, so the informers drop
		// them. The pods keep only what the gang controller reads.
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}: {Transform: gang.TransformPod()},
			},
		},
		Metrics: metricsserver.Options{
			BindAddress: opts.MetricsBindAddress,
		},
		HealthProbeBindAddress: opts.HealthProbeBindAddress,
		// The manager starts the webhook server on each replica, but only when
		// the server has a webhook.
		WebhookServer:              webhookServer,
		LeaderElection:             leaderElection.LeaderElect,
		LeaderElectionResourceLock: leaderElection.ResourceLock,
		LeaderElectionID:           leaderElection.ResourceName,
		LeaderElectionNamespace:    leaderElection.ResourceNamespace,
		LeaseDuration:              &leaderElection.LeaseDuration.Duration,
		RenewDeadline:              &leaderElection.RenewDeadline.Duration,
		RetryPeriod:                &leaderElection.RetryPeriod.Duration,
		// The process ends when the manager stops. Thus the leader releases
		// the lease at once, and another replica does not wait for it to
		// expire.
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       &shutdownTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the manager: %w", err)
	}

	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return nil, fmt.Errorf("failed to add the health check: %w", err)
	}

	if err := mgr.AddReadyzCheck("informers", informersSynced(mgr.GetCache())); err != nil {
		return nil, fmt.Errorf("failed to add the readiness check: %w", err)
	}

	if webhookServer != nil {
		if certWatcher != nil {
			if err := mgr.Add(certWatcher); err != nil {
				return nil, fmt.Errorf("failed to add the watcher of the webhook certificate: %w", err)
			}
		}

		if err := mgr.AddReadyzCheck("webhook", webhookServer.StartedChecker()); err != nil {
			return nil, fmt.Errorf("failed to add the readiness check of the webhook server: %w", err)
		}
	}

	return mgr, nil
}

// newWebhookServer returns the webhook server of the options in `serving`. It
// serves the certificate of --webhook-tls-cert-file, and loads it again when it
// changes. Without that file, it serves a self-signed certificate for
// localhost, as the core components do. It also returns the watcher of the
// certificate file, which the manager runs, or nil. The server does not offer
// HTTP/2, the same as the default webhook server of controller-runtime.
func newWebhookServer(serving *options.WebhookServingOptions) (webhook.Server, *certwatcher.CertWatcher, error) {
	minVersion, err := cliflag.TLSVersion(serving.MinTLSVersion)
	if err != nil {
		return nil, nil, fmt.Errorf("--webhook-tls-min-version: %w", err)
	}

	cipherSuites, err := cliflag.TLSCipherSuites(serving.CipherSuites)
	if err != nil {
		return nil, nil, fmt.Errorf("--webhook-tls-cipher-suites: %w", err)
	}

	var (
		getCertificate func(*tls.ClientHelloInfo) (*tls.Certificate, error)
		watcher        *certwatcher.CertWatcher
	)

	if serving.CertFile != "" {
		if watcher, err = certwatcher.New(serving.CertFile, serving.KeyFile); err != nil {
			return nil, nil, fmt.Errorf("failed to load the webhook certificate: %w", err)
		}

		getCertificate = watcher.GetCertificate
	} else {
		certificate, err := selfSignedCertificate()
		if err != nil {
			return nil, nil, err
		}

		klog.InfoS("No --webhook-tls-cert-file: the webhook server serves a self-signed certificate for localhost, " +
			"which the API server does not trust")

		getCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return certificate, nil }
	}

	host, port := serving.HostPort()

	return webhook.NewServer(webhook.Options{
		Host: host,
		Port: port,
		TLSOpts: []func(*tls.Config){func(c *tls.Config) {
			c.MinVersion = minVersion
			c.CipherSuites = cipherSuites
			c.GetCertificate = getCertificate
			c.NextProtos = []string{"http/1.1"}
		}},
	}), watcher, nil
}

// selfSignedCertificate creates a self-signed certificate for localhost.
func selfSignedCertificate() (*tls.Certificate, error) {
	certPEM, keyPEM, err := certutil.GenerateSelfSignedCertKey("localhost", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to generate the self-signed certificate of the webhook server: %w", err)
	}

	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("failed to load the self-signed certificate of the webhook server: %w", err)
	}

	return &certificate, nil
}

// informersSynced is a readiness check. It passes when the informers of c,
// such as the informer of the ValidationRequests, hold the objects of the API
// server.
func informersSynced(c cache.Cache) healthz.Checker {
	return func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), time.Second)
		defer cancel()

		if !c.WaitForCacheSync(ctx) {
			return errors.New("the informers have not synced")
		}

		return nil
	}
}

// restConfig returns the configuration of the client of the API server: the
// kubeconfig file, or the in-cluster configuration when kubeconfig is empty. It
// never uses the default kubeconfig of the user.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration; set --kubeconfig outside a cluster: %w", err)
		}

		return config, nil
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return config, nil
}
