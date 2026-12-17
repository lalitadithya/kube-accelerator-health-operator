// Package apiserver is the aggregated API server of the library. It serves
// the IncidentReports of a store in the API group
// library.accelerator-health.node.x-k8s.io, with the generic API server of
// k8s.io/apiserver. The kube-apiserver sends the requests of this group to it,
// as an APIService tells it.
package apiserver

import (
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library/install"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/store"
)

var (
	// Scheme has the types of the API of the library, and the options of get
	// and list.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Scheme
	Scheme = runtime.NewScheme()

	// Codecs serialize the types of Scheme.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Codecs
	Codecs = serializer.NewCodecFactory(Scheme)
)

// init installs the API of the library in Scheme. The generic server decodes
// the options of get and list as the version v1 of the empty group.
// AddToGroupVersion also adds the types of discovery and of the errors.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: init
// metrics-server: pkg/api/install.go: init
func init() {
	install.Install(Scheme)
	metav1.AddToGroupVersion(Scheme, schema.GroupVersion{Version: "v1"})
}

// ExtraConfig is the configuration of the library that the generic server
// does not have.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: ExtraConfig
type ExtraConfig struct {
	// Store holds the IncidentReports. New fails when it is nil.
	Store store.Store

	// Clock gives the creation time of a report, and its age in the table of
	// kubectl. Complete sets the real clock when it is nil.
	Clock clock.PassiveClock
}

// Config is the configuration of the library.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config
type Config struct {
	GenericConfig *genericapiserver.RecommendedConfig
	ExtraConfig   ExtraConfig
}

type completedConfig struct {
	GenericConfig genericapiserver.CompletedConfig
	ExtraConfig   *ExtraConfig
}

// CompletedConfig is the Config after Complete.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: CompletedConfig
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig
	// comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value. It changes cfg.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: Config.Complete
func (cfg *Config) Complete() CompletedConfig {
	if cfg.ExtraConfig.Clock == nil {
		cfg.ExtraConfig.Clock = clock.RealClock{}
	}

	return CompletedConfig{&completedConfig{
		GenericConfig: cfg.GenericConfig.Complete(),
		ExtraConfig:   &cfg.ExtraConfig,
	}}
}

// New returns the generic server with the API of the library. The server has
// no delegate: it answers NotFound to the paths of other groups.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: completedConfig.New
// metrics-server: pkg/api/install.go: Build
func (c completedConfig) New() (*genericapiserver.GenericAPIServer, error) {
	if c.ExtraConfig.Store == nil {
		return nil, errors.New("the library needs a store of the IncidentReports")
	}

	server, err := c.GenericConfig.New("library", genericapiserver.NewEmptyDelegate())
	if err != nil {
		return nil, fmt.Errorf("failed to create the generic API server: %w", err)
	}

	apiGroupInfo := genericapiserver.NewDefaultAPIGroupInfo(library.GroupName, Scheme, metav1.ParameterCodec, Codecs)
	apiGroupInfo.VersionedResourcesStorageMap[v1alpha1.SchemeGroupVersion.Version] = map[string]rest.Storage{
		"incidentreports": incidentreport.NewREST(c.ExtraConfig.Store, Scheme, c.ExtraConfig.Clock),
	}

	if err := server.InstallAPIGroup(&apiGroupInfo); err != nil {
		return nil, fmt.Errorf("failed to install the API group %s: %w", library.GroupName, err)
	}

	return server, nil
}
