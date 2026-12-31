package kubeclient

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// APIGroupRoute sends the requests of the API group of the apiserver straight to the apiserver.
type APIGroupRoute struct {
	// target is the scheme and the host of the apiserver.
	target *url.URL

	// apiserver sends the requests to the apiserver, and trusts the CA bundle of its certificate.
	apiserver http.RoundTripper
}

// NewAPIGroupRoute returns the route to the apiserver at apiserverURL, with the CA bundle of caFile.
func NewAPIGroupRoute(apiserverURL string, caFile string) (*APIGroupRoute, error) {
	target, err := url.Parse(apiserverURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse the URL of the apiserver: %w", err)
	}

	hostOnly := target.Scheme == "https" && target.Host != "" && strings.Trim(target.Path, "/") == ""
	if !hostOnly {
		return nil, fmt.Errorf(
			"the URL of the apiserver must be https://<host>[:<port>], with no path: %w",
			sharederrors.ErrInvalid,
		)
	}

	apiserver, err := transport.New(&transport.Config{TLS: transport.TLSConfig{CAFile: caFile}})
	if err != nil {
		return nil, fmt.Errorf("failed to create the transport to the apiserver: %w", err)
	}

	route := &APIGroupRoute{
		target:    target,
		apiserver: apiserver,
	}

	return route, nil
}

// Apply puts the route under the wrappers of config, so the token and the user agent of config reach the apiserver.
func (r *APIGroupRoute) Apply(config *rest.Config) {
	config.WrapTransport = transport.Wrappers(r.wrap, config.WrapTransport)
}

// wrap returns the transport of the route over kube, the transport to kube-apiserver.
func (r *APIGroupRoute) wrap(kube http.RoundTripper) http.RoundTripper {
	return &routedTransport{
		route: r,
		kube:  kube,
	}
}
