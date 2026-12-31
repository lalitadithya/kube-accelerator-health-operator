package validationtests

import (
	"time"
)

// TemplateKind is what runs the template of a ValidationTest.
type TemplateKind int

const (
	// KindRunner is the custom resource of a Kubernetes-native test runner.
	KindRunner TemplateKind = iota
	// KindJob is a batch/v1 Job, which the controller runs.
	KindJob
)

// The defaults of a ValidationTest.
const (
	// defaultMinimumNodesPerBatch is the smallest number of nodes in one run of a test that sets none.
	defaultMinimumNodesPerBatch = 1
	// defaultTimeout is the longest time of one attempt of a test that sets none.
	defaultTimeout = 30 * time.Minute
)

// The limits of the fields of a ValidationTest.
const (
	// maxPluginLength is the most characters of plugin: a DNS subdomain.
	maxPluginLength = 253
	// maxNodesPathLength is the most characters of nodesPath.
	maxNodesPathLength = 256
	// maxConditionTypeLength is the most characters of the type of a condition: a qualified name.
	maxConditionTypeLength = 316
	// maxPassIfLength is the most characters of passIf.
	maxPassIfLength = 4096
	// maxRetries is the most retries of a failed attempt.
	maxRetries = 10
	// minTimeout is the shortest timeout of an attempt, so that each attempt has an end.
	minTimeout = time.Second
)
