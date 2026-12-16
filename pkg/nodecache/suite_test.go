package nodecache

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The specs of this package test pure functions, so the suite starts no API server.
func TestNodeCache(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Node Cache Suite")
}
