// Package version holds the version of the product. The build sets it with the linker flag
// -X github.com/lalitadithya/kube-accelerator-health-operator/pkg/version.version=<version>. The build sets the git
// commit and the build date in k8s.io/component-base/version, which the flag --version shows. The build never sets
// the gitVersion of component-base: the generic apiserver reads it as its Kubernetes version.
package version

// NVSentinel: fault-quarantine/main.go: version

// version is the version of the product, or dev when the build did not set it.
var version = "dev"

// Get returns the version of the product: the value of the build, or dev.
func Get() string {
	return version
}
