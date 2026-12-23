// Package nodecache decides which fields of a Node a cache keeps, and gives the Node keys of the rules. It ports the
// nodecache package of NVSentinel.
//
// A Node has about a hundred labels, and on a large cluster the labels are most of the memory of an informer. The Node
// rules are configuration, so a component knows the keys that they read before the cache gets the first Node. The
// cache keeps only these label and annotation keys, and a rule reads a dropped key as absent.
//
// An expression that reads a map with no fixed key keeps the whole map. An expression that uses the whole Node keeps
// all of metadata, and for a NewNode rule or a readiness criterion all of the status. For a Node rule, the cache keeps
// spec and the small fields of metadata whole. Of the status, it keeps the conditions of the controllers and each top
// field that a NewNode rule or a readiness criterion reads. A rule sees no other part of the status. It never keeps the
// managed fields.
//
// Each stage reads the Node of its rules from the cache, so a rule gives the same result in each stage.
package nodecache
