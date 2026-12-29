// Package testenv starts the Kubernetes API server of envtest for the specs that need one, with the CRDs of the
// chart.
//
// The tests use only this API server, never a fake client. envtest runs no other component of a cluster. No scheduler
// binds a pod, and no kubelet runs or ends one. No garbage collector deletes the objects of a deleted owner, or removes
// the finalizer of a foreground deletion. A test does that work itself when it needs it.
//
// Start installs the CRDs of the folders crds and files/crds of the chart: files/crds holds the CRDs of the kinds that
// a database can keep. The API server also serves the native PodGroups of scheduling.k8s.io/v1beta1 with the feature
// gate GenericWorkload, which a cluster of Kubernetes 1.37 turns off by default.
// It finds the binaries in KUBEBUILDER_ASSETS, which "make test" sets. Else it uses the directory where setup-envtest
// installs DefaultKubernetesVersion, the ENVTEST_K8S_VERSION of the Makefile.
//
// ManagerOptions skips the check of unique controller names, so several tests of a package can each run a manager
// with the same controllers. The specs of the apiserver use the users of AddUser: the apiserver authenticates and
// authorizes its clients with this API server.
package testenv
