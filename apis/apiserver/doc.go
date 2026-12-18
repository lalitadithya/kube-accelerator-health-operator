// Package apiserver names the API group of the apiserver, its internal version and its resources. The API has no
// internal types: the scheme registers the Go types of v1alpha1 as the internal version too, so the server needs no
// conversions. The versions that clients use are in the packages under this package. The apiserver serves the API as
// an aggregated API, so the API has no CRD.
package apiserver
