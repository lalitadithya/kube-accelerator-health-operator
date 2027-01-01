package testenv

import (
	"net/http"
	"net/http/httptest"
)

// BusyServer starts a server that answers each request with a 429 of the flow control and a Retry-After of 30 seconds.
func BusyServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("Retry-After", busyRetryAfter)
		writer.WriteHeader(http.StatusTooManyRequests)
		_, _ = writer.Write([]byte(tooManyRequests))
	}))
}
