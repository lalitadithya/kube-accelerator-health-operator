// Package install adds the API of the apiserver to a scheme.
//
// Install adds the internal version and v1alpha1, with the options of get and list, and makes v1alpha1 the preferred
// version of the group. Each Go type is both the internal version and v1alpha1, because the Incidents and the
// IncidentReports use the types of their CRDs. Thus a conversion between the two versions only sets the kind, and
// keeps each field. The API has no conversions and no defaults.
package install
