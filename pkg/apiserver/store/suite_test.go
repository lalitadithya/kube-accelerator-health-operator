package store

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestStore runs the specs of the stores of the apiserver. A store holds its
// data itself, so the suite starts no API server.
func TestStore(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Store Suite")
}
