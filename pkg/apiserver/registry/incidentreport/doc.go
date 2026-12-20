// Package incidentreport serves the IncidentReports as the resource incidentreports of the API of the apiserver:
// create, get, list, and the table that kubectl prints.
//
// A report does not change after its create, so the resource has no update, no patch and no delete. It serves no
// watch either, so its storage needs none. Discovery lists the verbs that the interfaces of REST give. The generic
// registry of k8s.io/apiserver keeps the reports over a storage.Interface, which the RESTOptions select.
//
// A report with no name gets a UUID name. The apiserver refuses generateName. A report has no status: the decoder of
// the server removes a status from a request. Each page of a list reads the revision of the first page, on any
// replica, while the storage keeps that revision.
package incidentreport
