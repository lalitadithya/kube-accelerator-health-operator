// Command quarantine is the quarantine stage of the accelerator health
// pipeline. It quarantines the nodes of the open Incidents, so that they get no
// new workloads.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // The import registers the JSON log format.

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/quarantine/app"
)

func main() {
	command := app.NewQuarantineCommand()
	code := cli.Run(command)
	os.Exit(code)
}
