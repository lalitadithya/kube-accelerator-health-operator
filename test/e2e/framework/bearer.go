package framework

import (
	"context"
)

// bearer is a token, as gRPC credentials of one call. gRPC sends it only over TLS.
type bearer string

// GetRequestMetadata returns the authorization header of the token.
func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

// RequireTransportSecurity tells gRPC to send the token only over TLS.
func (bearer) RequireTransportSecurity() bool {
	return true
}
