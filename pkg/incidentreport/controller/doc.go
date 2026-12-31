// Package controller implements the incidentreport controller: the reaper of the IncidentReports of the history in
// custom resources. Such reports have no owner and no retention, and the kube-apiserver keeps each one in its watch
// cache.
//
// The controller watches only the metadata of the IncidentReports. Each reconcile deletes a report one hour after its
// creation, with a UID precondition, one delete for each report. A younger report requeues at its age of one hour. A
// report that is gone, or that another report with the same name replaced, needs no delete.
//
// The controller is off with `--controllers=*`. The chart turns it on only when the history stores its reports as
// custom resources.
package controller
