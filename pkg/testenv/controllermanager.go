package testenv

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
)

// ControllerManager is a manager as one controller sees it: the shared cache, and the clients and Events of it.
type ControllerManager struct {
	ctrl.Manager

	// config is the configuration of the ServiceAccount of the controller.
	config *rest.Config
	// client reads the shared cache, and writes with the ServiceAccount of the controller.
	client client.Client
	// apiReader reads the API server with the ServiceAccount of the controller.
	apiReader client.Reader
	// events writes the Events of the controller with its ServiceAccount.
	events record.EventRecorderLogger
}

// newControllerManager returns mgr as the controller of serviceAccount, with config, sees it. Its Events stop with mgr.
func newControllerManager(mgr ctrl.Manager, config *rest.Config, serviceAccount string) (*ControllerManager, error) {
	cachedClient, err := client.New(config, client.Options{
		Scheme: mgr.GetScheme(),
		Mapper: mgr.GetRESTMapper(),
		Cache:  &client.CacheOptions{Reader: mgr.GetCache()},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client: %w", err)
	}

	apiReader, err := client.New(config, client.Options{
		Scheme: mgr.GetScheme(),
		Mapper: mgr.GetRESTMapper(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the API reader: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	broadcaster := record.NewBroadcaster()
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: clientset.CoreV1().Events("")})

	stopEvents := manager.RunnableFunc(func(ctx context.Context) error {
		<-ctx.Done()
		broadcaster.Shutdown()

		return nil
	})
	if err := mgr.Add(stopEvents); err != nil {
		return nil, fmt.Errorf("failed to add the stop of the Events: %w", err)
	}

	return &ControllerManager{
		Manager:   mgr,
		config:    config,
		client:    cachedClient,
		apiReader: apiReader,
		events:    broadcaster.NewRecorder(mgr.GetScheme(), corev1.EventSource{Component: serviceAccount}),
	}, nil
}

// GetClient returns the client of the controller, which reads the shared cache.
func (m *ControllerManager) GetClient() client.Client {
	return m.client
}

// GetAPIReader returns the client of the controller that reads the API server.
func (m *ControllerManager) GetAPIReader() client.Reader {
	return m.apiReader
}

// GetConfig returns the configuration of the ServiceAccount of the controller.
func (m *ControllerManager) GetConfig() *rest.Config {
	return m.config
}

// GetEventRecorder returns the recorder of the controller, never the one of the manager.
func (m *ControllerManager) GetEventRecorder(string) recorder.EventRecorder {
	return record.NewEventRecorderAdapter(m.events)
}

// GetEventRecorderFor returns the core/v1 recorder of the controller, never the one of the manager.
func (m *ControllerManager) GetEventRecorderFor(string) record.EventRecorder {
	return m.events
}
