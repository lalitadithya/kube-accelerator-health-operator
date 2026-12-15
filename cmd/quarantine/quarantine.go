// Command quarantine is the quarantine stage of the accelerator health
// pipeline: it keeps the nodes of the open Incidents from accepting new
// workloads.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // for JSON log format registration

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/quarantine/app"
)

func main() {
	command := app.NewQuarantineCommand()
	code := cli.Run(command)
	os.Exit(code)
}
