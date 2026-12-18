//go:build e2e

// Package incidents holds the end-to-end tests of the Incidents: the TTL controller, and the writes of the incident
// service of the apiserver for a Node that someone deleted or created again. They also test the node condition
// controller, and the history of the incidents in the apiserver.
package incidents

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

func TestIncidents(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incidents end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
})
