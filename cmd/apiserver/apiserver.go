// Command apiserver keeps the history of the incidents of the accelerator
// health pipeline. It serves the IncidentReports as an aggregated API server.
package main

import (
	"os"

	"k8s.io/component-base/cli"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app"
	// The import registers the JSON log format, with the module and the version on each line.
	_ "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
)

func main() {
	command := app.NewAPIServerCommand()
	code := cli.Run(command)
	os.Exit(code)
}
