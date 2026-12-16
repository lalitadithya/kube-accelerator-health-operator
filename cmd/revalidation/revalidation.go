// Command revalidation is the revalidation stage of the accelerator health
// pipeline: it validates the nodes whose failures are resolved.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // The import registers the JSON log format.

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/revalidation/app"
)

func main() {
	command := app.NewRevalidationCommand()
	code := cli.Run(command)
	os.Exit(code)
}
