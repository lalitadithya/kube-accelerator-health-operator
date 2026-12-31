package main

// The exit codes of the check of --once.
const (
	// exitPassed tells that the node has no incident.
	exitPassed = 0
	// exitFailed tells that the client reported the incident of the node.
	exitFailed = 1
	// exitError tells that the client could not read the node, decode the annotation, or report the incident.
	exitError = 2
)
