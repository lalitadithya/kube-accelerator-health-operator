// Command apiserver keeps the history of the incidents of the accelerator
// health pipeline. It serves the IncidentReports as an aggregated API server.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // The import registers the JSON log format.

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app"
)

func main() {
	command := app.NewAPIServerCommand()
	code := cli.Run(command)
	os.Exit(code)
}
