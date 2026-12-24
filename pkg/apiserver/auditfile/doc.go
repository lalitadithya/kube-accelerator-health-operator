// Package auditfile keeps the audit files of the apiserver in a folder of its node: a hostPath volume of the chart.
//
// Each apiserver pod writes its audit events to the file of its pod name in the folder. The audit log backend of the
// generic API server rotates the file. The kubelet makes a hostPath folder for root, and the apiserver runs with no
// root rights. Thus an init container of the apiserver gives the folder to the user of the apiserver first: [Own].
//
// The rotation removes the old backups of a file only while its pod runs. At its start, the apiserver removes the
// audit files of the folder that are older than the max age, also the files of deleted pods: [Prune]. Prune removes
// only the files named *.log and the compressed backups of the rotation. It logs each removal, and keeps each other
// file.
package auditfile
