// Command drainer is the drain stage of the accelerator health pipeline: it
// moves the workloads off the nodes that the quarantine stage quarantined.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // The import registers the JSON log format.

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/drainer/app"
)

func main() {
	command := app.NewDrainerCommand()
	code := cli.Run(command)
	os.Exit(code)
}
