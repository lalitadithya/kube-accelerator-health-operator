// Package gang gives the parts of the gangs of the preflight checks that the webhook and the preflight controller
// share: the names and the data of the gang ConfigMaps, and the PodGroup lookups.
//
// The Preflight rule of a pod can have a gang discovery: native Kubernetes, or a PodGroup scheduler. The pod names its
// PodGroup, which gives the size of the gang. The ConfigMap of the gang volume must have the name of the gang. A
// minCountExpr that returns no number, an int or a double, stops the start.
package gang
