package main

import (
	"context"
	"fmt"
	"os"
	"strings"
)

// tokenFromFile is the token in a file, as gRPC credentials that read the file again at each call.
type tokenFromFile string

// GetRequestMetadata returns the authorization header of the token.
func (f tokenFromFile) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	token, err := os.ReadFile(string(f))
	if err != nil {
		return nil, fmt.Errorf("failed to read the token: %w", err)
	}

	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(token))}, nil
}

// RequireTransportSecurity tells gRPC to send the token only over TLS.
func (tokenFromFile) RequireTransportSecurity() bool {
	return true
}
