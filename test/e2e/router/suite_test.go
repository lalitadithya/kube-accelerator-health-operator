//go:build e2e

// Package router holds the end-to-end tests of the router: the TTL controller of the Incidents, and the writes of the
// router for a Node that someone deleted or created again. They also test the node condition controller, and the
// history of the incidents in the apiserver.
package router

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

func TestRouter(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Router end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
})
