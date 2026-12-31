// Package types holds the constants that mean the same in two or more packages: the names of the controllers, of the
// metrics and of the storage. It also holds the states of the remediation requests, and the test container settings.
//
// A constant of the API, such as the reason of a condition or the key of a label, stays in the API package. A
// constant of one package stays in the types.go of that package. Each file imports this package as sharedtypes,
// because many files also import k8s.io/apimachinery/pkg/types.
package types
