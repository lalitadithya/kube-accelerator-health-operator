package app

import (
	"context"
	"fmt"
	"net"

	"github.com/go-logr/logr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/node-agent/app/options"
	nodeagentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeagent/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeagent/relay"
)

// NewConfig creates the manager and the controller of the process, but runs none of them.
// NVSentinel: pod-device-mapper/main.go: runMapper
func NewConfig(opts options.CompletedOptions, logger logr.Logger) (*Config, error) {
	config, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to configure the client: %w", err)
	}

	config = rest.AddUserAgent(config, serviceName)
	config.QPS = opts.KubeAPIQPS
	config.Burst = opts.KubeAPIBurst

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	podDeviceMapper, err := nodeagentcontroller.NewPodDeviceMapper(
		opts.DeviceKinds,
		clientset,
		opts.NodeName,
		podResourcesSocket,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create the pod device mapper: %w", err)
	}

	incidentRelay, err := relay.New(relay.Options{
		Socket:    opts.IncidentRelaySocket,
		NodeName:  opts.NodeName,
		Address:   opts.IncidentServiceAddress,
		CAFile:    opts.IncidentServiceCAFile,
		TokenFile: opts.IncidentServiceTokenFile,
		InfoOnly:  opts.IncidentRelayInfoOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the incident relay: %w", err)
	}

	mgr, err := newManager(config, opts, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to set up the manager: %w", err)
	}

	return &Config{
		Manager: mgr,
		Source: nodeagentcontroller.NewSource(
			"https://"+net.JoinHostPort(opts.KubeletHost, kubeletPort),
			tokenFile,
			period,
		),
		PodDeviceMapper: podDeviceMapper,
		Relay:           incidentRelay,
	}, nil
}

// newManager creates the manager with the endpoints, no leader election, and logger in the context of each runnable.
func newManager(config *rest.Config, opts options.CompletedOptions, logger logr.Logger) (ctrl.Manager, error) {
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(config, ctrl.Options{
		Logger: logger,
		BaseContext: func() context.Context {
			return klog.NewContext(context.Background(), logger)
		},
		Metrics:                 metricsserver.Options{BindAddress: opts.MetricsBindAddress},
		HealthProbeBindAddress:  opts.HealthProbeBindAddress,
		GracefulShutdownTimeout: &shutdownTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the controller-runtime manager: %w", err)
	}

	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return nil, fmt.Errorf("failed to add the health check: %w", err)
	}

	return mgr, nil
}

// restConfig returns the configuration of kubeconfig, or the in-cluster one, and never the default kubeconfig.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration: %w", err)
		}

		return config, nil
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return config, nil
}
