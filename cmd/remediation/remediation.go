// Command remediation is the remediation stage of the accelerator health
// pipeline: it remediates the nodes that the drain stage drained.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // for JSON log format registration

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/remediation/app"
)

func main() {
	command := app.NewRemediationCommand()
	code := cli.Run(command)
	os.Exit(code)
}
