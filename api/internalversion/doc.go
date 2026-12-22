// Package internalversion gives the internal version of the API of the apiserver.
//
// The apiserver decodes each request to the internal version. The API has no internal types: the scheme registers the
// Go types of v1alpha1 as the internal version too, so the server needs no conversions. The apiserver serves the API
// as an aggregated API, so the API has no CRD. Package install adds the API to a scheme, and package validation checks
// the IncidentReports and the writes of the spec of an Incident.
package internalversion
