// Package auditfile keeps the audit files of the apiserver in a folder of its node: a hostPath volume of the chart.
//
// Each apiserver pod writes its audit events to the file of its pod name in the folder. The audit log backend of the
// generic API server rotates the file. The kubelet makes a hostPath folder for root, and the apiserver runs with no
// root rights. Thus an init container of the apiserver gives the folder to the user of the apiserver first: [Own].
//
// The rotation removes the old backups of a file only while its pod runs. At its start and then each hour, the
// apiserver removes the files of the gone pods older than the max age: [Prune]. Prune removes only the files named
// *.log, their backups and their lock files.
//
// Replicas on one node share the folder. Thus each apiserver holds an flock(2) lock of the file <pod>.lock while it
// runs: [Lock]. Prune keeps the files of a pod whose lock a process holds, also an idle file. A second process with
// the same audit file does not start.
package auditfile
