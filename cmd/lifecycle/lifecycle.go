// Command lifecycle is the lifecycle stage of the accelerator health pipeline:
// it runs the validation tests, requests the validation of new nodes, and adds
// preflight checks to the pods of the workloads.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // The import registers the JSON log format.

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/lifecycle/app"
)

func main() {
	command := app.NewLifecycleCommand()
	code := cli.Run(command)
	os.Exit(code)
}
