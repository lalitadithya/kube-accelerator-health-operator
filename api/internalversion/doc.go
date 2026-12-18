// Package internalversion is the internal version of the API of the apiserver: the version that the server decodes a
// request to, and the resources of the API. The API has no internal types: the scheme registers the Go types of
// v1alpha1 as the internal version too, so the server needs no conversions. Package install adds the API to a scheme,
// and package validation checks the IncidentReports. The apiserver serves the API as an aggregated API, so the API has
// no CRD.
package internalversion
