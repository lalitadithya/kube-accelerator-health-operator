//go:build e2e

// Package quarantine holds the end-to-end tests of the quarantine stage. They port the end-to-end tests of
// fault-quarantine of NVSentinel.
package quarantine

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

func TestQuarantine(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Quarantine end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
})
