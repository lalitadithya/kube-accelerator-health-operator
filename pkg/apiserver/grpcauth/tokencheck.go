package grpcauth

import (
	"context"
	"encoding/base64"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MaxTokenLength is the longest bearer token of a call, in bytes: about eight times a service account token.
const MaxTokenLength = 8192

// jwsParts is the number of the parts of a compact JWS: the header, the payload and the signature.
const jwsParts = 3

// CheckToken refuses with Unauthenticated a call with no bearer token or a malformed one, and counts the refusal.
func CheckToken(ctx context.Context) error {
	token, present, err := BearerTokenFromContext(ctx)
	if err == nil {
		err = checkTokenForm(token, present)
	}

	if err != nil {
		authRefusals.WithLabelValues(codes.Unauthenticated.String()).Inc()
	}

	return err
}

// checkTokenForm refuses a token that is absent, longer than MaxTokenLength, or not a compact JWS of base64url parts.
func checkTokenForm(token string, present bool) error {
	switch {
	case !present:
		return status.Error(codes.Unauthenticated, "the request has no token: send the token of a service account "+
			"in the metadata authorization, as Bearer <token>")
	case len(token) > MaxTokenLength:
		return status.Errorf(codes.Unauthenticated, "the bearer token has %d bytes: a token has at most %d bytes",
			len(token), MaxTokenLength)
	}

	parts := strings.SplitN(token, ".", jwsParts+1)
	if len(parts) != jwsParts {
		return status.Errorf(codes.Unauthenticated, "the bearer token is not a compact JWS: it must have %d parts "+
			"with a dot between them", jwsParts)
	}

	for _, part := range parts {
		decoded, err := base64.RawURLEncoding.DecodeString(part)
		if err != nil || len(decoded) == 0 {
			return status.Error(codes.Unauthenticated, "the bearer token is not a compact JWS: each of its parts "+
				"must be base64url with no padding, and not empty")
		}
	}

	return nil
}
