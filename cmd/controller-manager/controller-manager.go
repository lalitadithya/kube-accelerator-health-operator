package main

import (
	"os"

	"k8s.io/component-base/cli"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app"
	_ "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
)

// main runs the command of the controller-manager, and exits with its exit code.
func main() {
	command := app.NewControllerManagerCommand()
	code := cli.Run(command)
	os.Exit(code)
}
