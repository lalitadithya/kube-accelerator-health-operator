// Package validationtests loads the ValidationTests: YAML files of the API, and no custom resources.
//
// The chart mounts each ConfigMap of the tests as a folder, with one test in each key. Load reads them once, at
// the start. It skips the files that the kubelet adds, whose names start with "..".
//
// Load decodes each file strictly: an unknown field, or a second YAML document, is an error. It checks each template
// as the API server checks an embedded resource: apiVersion, kind and metadata. It decodes a Job or a Pod strictly,
// and checks that the nodesPath of a runner template can take the nodes.
//
// Load applies the rules and defaults of the former CRD. A Job needs successCondition and failureCondition, and takes
// no nodesPath. A runner template needs all three. A Pod takes none of them, and no passIf: only a Preflight rule runs
// it. The defaults are one node in a batch, the batchFailurePolicy Fail, and a timeout of 30 minutes. Load refuses a
// timeout under 1 second, so that each attempt has an end, and a glob pattern that does not parse.
//
// Each error, such as two tests with one name, stops the start. A process also stops when a rule names a test of no
// file. Only a Preflight rule can name a test that PreflightOnly reports.
package validationtests
