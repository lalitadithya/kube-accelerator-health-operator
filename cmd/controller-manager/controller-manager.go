// Command controller-manager runs the controllers of the accelerator health pipeline, one controller in each process,
// as --controller selects.
package main

import (
	"os"

	"k8s.io/component-base/cli"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app"
	// The import registers the JSON log format, with the module and the version on each line.
	_ "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
)

func main() {
	command := app.NewControllerManagerCommand()
	code := cli.Run(command)
	os.Exit(code)
}
