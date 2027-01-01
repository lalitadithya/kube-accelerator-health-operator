// Package validationtests loads the ValidationTests, YAML files of the API, and prepares them for the validation
// controller.
//
// The chart mounts each ConfigMap of the tests as a folder, with one test in each key. Load reads them once at the
// start, and skips the files of the kubelet, which start with "..".
//
// Load decodes each file and each Job or Pod template strictly: an unknown field, or a second YAML document, is an
// error. It checks each template as the API server checks an embedded resource, and that the nodesPath of a runner
// template can take the nodes.
//
// A Job needs successCondition and failureCondition, takes no nodesPath, and takes supportsBatchingNodes only with a
// plugin. A runner template needs all three. A Pod takes none of them, and no passIf: only a Preflight rule runs it.
// The defaults are one node in a batch, the batchFailurePolicy Fail, and a timeout of 30 minutes. Load refuses a
// timeout under 1 second and a glob pattern that does not parse.
//
// Each error stops the start, as does a rule that names a test of no file or a PreflightOnly test. NewTests compiles
// passIf, and tells why the controller cannot run a test.
package validationtests
