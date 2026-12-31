package server

import (
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apiserver/pkg/endpoints/openapi"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	"k8s.io/apiserver/pkg/storage/storagebackend"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/install"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

var (
	// Scheme has the types of the API of the apiserver, and the options of get and list.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Scheme
	Scheme = runtime.NewScheme()

	// Codecs serialize the types of Scheme.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Codecs
	Codecs = serializer.NewCodecFactory(Scheme)
)

// init installs the API of the apiserver in Scheme, and the options of get and list in the empty group v1.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: init
// metrics-server: pkg/api/install.go: init
func init() {
	install.Install(Scheme)
	metav1.AddToGroupVersion(Scheme, schema.GroupVersion{Version: "v1"})
}

// NewDefinitionNamer returns the namer of the OpenAPI definitions: the group, version and kind of the served version.
func NewDefinitionNamer() *openapi.DefinitionNamer {
	served := runtime.NewScheme()
	incidentv1alpha1.AddServedTypes(served, incidentv1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, incidentv1alpha1.APIGroupVersion)
	metav1.AddToGroupVersion(served, schema.GroupVersion{Version: "v1"})

	return openapi.NewDefinitionNamer(served)
}

// RESTOptions returns the options of the generic registry of a resource, with the JSON of v1alpha1 and the decorator.
func RESTOptions(resource schema.GroupResource, decorator generic.StorageDecorator) generic.RESTOptions {
	return generic.RESTOptions{
		StorageConfig: &storagebackend.ConfigForResource{
			Codec:               Codecs.LegacyCodec(incidentv1alpha1.APIGroupVersion),
			EncodeVersioner:     incidentv1alpha1.APIGroupVersion,
			EventsHistoryWindow: storagebackend.DefaultEventsHistoryWindow,
			GroupResource:       resource,
		},
		Decorator:      decorator,
		ResourcePrefix: resource.Resource,
	}
}

// Config is the configuration of the apiserver.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config
type Config struct {
	// GenericConfig is the configuration of the generic server.
	GenericConfig *genericapiserver.RecommendedConfig
	// ExtraConfig is the configuration that the generic server does not have.
	ExtraConfig ExtraConfig
}

// Complete completes the configuration of the generic server.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config.Complete
func (cfg *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{
		GenericConfig: cfg.GenericConfig.Complete(),
		ExtraConfig:   &cfg.ExtraConfig,
	}}
}

// useStoreFeatures makes the feature checker of k8s.io/apiserver report RequestWatchProgress, once in the process.
var useStoreFeatures = sync.OnceFunc(func() { mvcc.UseStoreFeatures() })

// incidentsCheck returns the check of the first list of the watch cache of the Incidents.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/storage_readiness_hook.go: StorageReadinessHook.Hook
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator.go: shouldDelegateListOnNotReadyCache
func incidentsCheck(incidents *genericregistry.Store) healthz.HealthChecker {
	var listed atomic.Bool

	return healthz.NamedCheck("storage-incidents", func(*http.Request) error {
		if listed.Load() {
			return nil
		}

		if err := incidents.ReadinessCheck(); err != nil {
			return fmt.Errorf("failed to fill the watch cache of the Incidents: %w", err)
		}

		listed.Store(true)

		return nil
	})
}
