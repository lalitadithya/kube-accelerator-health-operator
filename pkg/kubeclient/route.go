package kubeclient

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// apiGroupPath starts the path of each request of the API group of the apiserver, but not of the discovery of /apis.
const apiGroupPath = "/apis/" + incidentv1alpha1.APIGroupName + "/"

// APIGroupRoute sends the requests of the API group of the apiserver straight to the apiserver.
type APIGroupRoute struct {
	// target is the scheme and the host of the apiserver.
	target *url.URL

	// apiserver sends the requests to the apiserver, and trusts the CA bundle of its certificate.
	apiserver http.RoundTripper
}

// routedTransport sends the requests of the API group on the route, and the other requests to kube-apiserver.
type routedTransport struct {
	// route is the route to the apiserver.
	route *APIGroupRoute

	// kube sends the other requests to kube-apiserver.
	kube http.RoundTripper
}

// NewAPIGroupRoute returns the route to the apiserver at apiserverURL, with the CA bundle of caFile.
func NewAPIGroupRoute(apiserverURL string, caFile string) (*APIGroupRoute, error) {
	target, err := url.Parse(apiserverURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse the URL of the apiserver: %w", err)
	}

	hostOnly := target.Scheme == "https" && target.Host != "" && strings.Trim(target.Path, "/") == ""
	if !hostOnly {
		return nil, errors.New("the URL of the apiserver must be https://<host>[:<port>], with no path")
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

// RoundTrip sends a request of the API group to the apiserver, and another request to kube-apiserver.
func (t *routedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	inGroup := strings.HasPrefix(request.URL.Path, apiGroupPath)
	if !inGroup {
		return t.kube.RoundTrip(request)
	}

	routed := request.Clone(request.Context())
	routed.URL.Scheme = t.route.target.Scheme
	routed.URL.Host = t.route.target.Host
	routed.Host = ""

	return t.route.apiserver.RoundTrip(routed)
}

// WrappedRoundTripper returns the transport to kube-apiserver, for the close of its idle connections.
func (t *routedTransport) WrappedRoundTripper() http.RoundTripper {
	return t.kube
}
