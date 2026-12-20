// Package version holds the version of the product.
//
// The build sets the version with this linker flag. With no flag, the version is dev.
//
//	-X github.com/lalitadithya/kube-accelerator-health-operator/pkg/version.version=<version>
//
// The build sets the git commit and the build date in k8s.io/component-base/version, which the flag --version shows.
// The build never sets the gitVersion of component-base, because the generic apiserver reads it as its Kubernetes
// version.
package version
