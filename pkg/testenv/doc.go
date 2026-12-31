// Package testenv starts the Kubernetes API server of envtest for the specs, with the CRDs of the chart.
//
// The tests use only this API server, never a fake client. envtest runs no scheduler, kubelet, garbage collector or
// aggregation controller. A test does their work when it needs it.
//
// Start installs the CRDs of the chart folders crds and files/crds, and serves the native PodGroups with the feature
// gate GenericWorkload. It finds the binaries in KUBEBUILDER_ASSETS, which "make test" sets, or else where
// setup-envtest installs DefaultKubernetesVersion.
//
// InstallRBAC renders the RBAC of the controller-manager with the helm of the PATH, and creates it. It adds the rules
// of the labeled ClusterRoles to the aggregation rules, so create the ClusterRole of a test runner before it. A spec
// runs the manager and its cache with ManagerConfig, and each controller with ControllerConfig or NewManager. A call
// with no verb in the chart fails with Forbidden. Admin is only for setup. InstallNodeAgentRBAC does the same for the
// node-agent, and returns its configuration.
//
// ManagerOptions skips the check of unique controller names, so the tests of a package can each run a manager with the
// same controllers. The specs of the apiserver use the users of AddUser.
package testenv
