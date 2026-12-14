// Command router is the entry point of the accelerator health pipeline:
// knowledge plugins report incidents to it over gRPC.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register" // for JSON log format registration

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/router/app"
)

func main() {
	command := app.NewRouterCommand()
	code := cli.Run(command)
	os.Exit(code)
}
