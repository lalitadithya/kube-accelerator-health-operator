// Package conformance holds the specs that each driver of the Incidents in the storage layer mvcc runs.
//
// The specs run the conformance tests of the storage.Interface of k8s.io/apiserver that the narrow contract of mvcc
// covers. They leave out the tests of the features that the store does not have.
//
// Each spec runs one upstream test against a new Store over a new driver, as a subtest of the suite. A skip fails the
// spec, unless the table gives the reason, because t.Run reports a skipped test as passed.
//
// With the option Cacher, the specs run only the upstream tests, through the watch cache with the feature checker of
// the apiserver. The watch cache serves the watches that the store cannot serve. These specs turn on the consistency
// checker of each cache, as the apiserver does, and a mismatch panics.
//
// The specs also run traps, which come from the known bugs of other storage layers on a database. They check a list
// with writes between its internal pages, and an object that does not decode.
//
// mvcc.UseStoreFeatures and CheckCaches change global values of k8s.io/apiserver: call them and their restore functions
// only when no cache and no request runs.
package conformance
