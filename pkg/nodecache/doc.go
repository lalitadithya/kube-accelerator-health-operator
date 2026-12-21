// Package nodecache decides which fields of a Node a cache keeps, and gives the Node keys of the rules. It ports the
// nodecache package of NVSentinel.
//
// A Node has about a hundred labels, and on a large cluster the labels are most of the memory of an informer. The Node
// rules are configuration, so a component knows the keys that they read before the cache gets the first Node. The
// cache keeps only these label and annotation keys, and a rule reads a dropped key as absent.
//
// An expression that reads a map with no fixed key keeps the whole map. An expression that uses the whole Node, or
// that does not parse, keeps all of metadata. For a Node rule, the cache keeps spec and the small fields of metadata
// whole. Of the status, it keeps only the conditions of the failure types, for the node condition controller. A rule
// sees no other part of the status. It never keeps the managed fields.
//
// Each stage reads the Node of its rules from the cache. A rule reads only the keys that the cache keeps, so it gives
// the same result in each stage.
package nodecache
