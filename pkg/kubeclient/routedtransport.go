package kubeclient

import (
	"net/http"
	"strings"
)

// routedTransport sends the requests of the API group on the route, and the other requests to kube-apiserver.
type routedTransport struct {
	// route is the route to the apiserver.
	route *APIGroupRoute

	// kube sends the other requests to kube-apiserver.
	kube http.RoundTripper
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
