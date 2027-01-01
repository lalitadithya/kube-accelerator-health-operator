package service

import (
	"net/http"
)

// roundTripperFunc is a function that sends one HTTP request, as an http.RoundTripper of a client configuration.
type roundTripperFunc func(*http.Request) (*http.Response, error)

// RoundTrip sends request with the function.
func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
