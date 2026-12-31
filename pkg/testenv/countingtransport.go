package testenv

import (
	"net/http"
	"strings"
	"sync/atomic"

	"k8s.io/client-go/rest"
)

// countingTransport counts the creates of one resource, and holds each one until its gate opens.
type countingTransport struct {
	// next sends the requests.
	next http.RoundTripper
	// resource is the plural name of the resource whose creates count.
	resource string
	// creates counts the creates of the resource.
	creates *atomic.Int32
	// gate holds each create until it closes, or is nil for no wait.
	gate <-chan struct{}
}

// CountingConfig returns a copy of base that counts its creates of the resource, each held by gate unless it is nil.
func CountingConfig(base *rest.Config, resource string, creates *atomic.Int32, gate <-chan struct{}) *rest.Config {
	config := rest.CopyConfig(base)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return &countingTransport{
			next:     next,
			resource: resource,
			creates:  creates,
			gate:     gate,
		}
	})

	return config
}

// RoundTrip counts a create of the resource, and sends it after the gate opens, or ends it with the request.
func (t *countingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	createsResource := request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/"+t.resource)
	if !createsResource {
		return t.next.RoundTrip(request)
	}

	t.creates.Add(1)

	if t.gate != nil {
		select {
		case <-t.gate:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
	}

	return t.next.RoundTrip(request)
}
