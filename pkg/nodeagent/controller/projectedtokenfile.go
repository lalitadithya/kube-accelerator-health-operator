package controller

import (
	"fmt"
	"os"
	"strings"

	"golang.org/x/oauth2"
)

// projectedTokenFile is a token source that reads the file for each request, so a request sends a rotated token.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: projectedTokenFile
type projectedTokenFile string

// Token returns the token in the file, with no white space around it.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: projectedTokenFile.Token
func (path projectedTokenFile) Token() (*oauth2.Token, error) {
	tokenBytes, err := os.ReadFile(string(path))
	if err != nil {
		return nil, fmt.Errorf("failed to read the token file %s: %w", string(path), err)
	}

	return &oauth2.Token{AccessToken: strings.TrimSpace(string(tokenBytes))}, nil
}
