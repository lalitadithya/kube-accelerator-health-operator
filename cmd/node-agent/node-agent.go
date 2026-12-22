package main

import (
	"os"

	"k8s.io/component-base/cli"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/node-agent/app"
	_ "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logfields"
)

// main runs the command of the node-agent, and exits with its exit code.
// NVSentinel: pod-device-mapper/main.go: main
func main() {
	command := app.NewNodeAgentCommand()
	code := cli.Run(command)
	os.Exit(code)
}
