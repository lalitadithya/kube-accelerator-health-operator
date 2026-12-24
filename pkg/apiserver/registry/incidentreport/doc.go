// Package incidentreport serves the IncidentReports as the resource incidentreports of the API of the apiserver:
// create, get, list, watch, and the table that kubectl prints.
//
// A report does not change after its create, so the resource has no update, no patch and no delete. Discovery lists
// the verbs that the interfaces of REST give. The generic registry of k8s.io/apiserver keeps the reports over a
// storage.Interface, which the RESTOptions select.
//
// The reports have no watch cache: there are many, and a cache keeps each one in memory. Each watch is a watch of the
// database, with the selectors of a list, and it holds a connection. Thus a replica serves at most maxWatches watches.
// Over the limit, a watch gets TooManyRequests with a Retry-After of one second. A watch needs the resourceVersion of a
// list: the history has no retention, so initial events could send each report.
//
// A report with no name gets a UUID name. The apiserver refuses generateName. A report has no status: the decoder of
// the server removes a status from a request. Each page of a list reads the revision of the first page, on any
// replica, while the storage keeps that revision.
package incidentreport
