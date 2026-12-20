// Package celfields finds the field paths that a compiled CEL expression reads from an object variable. A caller
// prunes an informer cache to these paths. The package ports the celfields package of NVSentinel.
//
// A path is a list of segments, and stands for the whole subtree under it. Thus it covers each element of a
// comprehension, and each key of a computed index. A use of the whole object, such as size(resource), gives no paths,
// and the caller must cache the whole object. A cache with only some of the fields that the expression reads changes
// the results.
//
// A membership test such as 'k' in node.metadata.labels reads only the key k, because a map pruned to k gives the
// same answer. The rules guard each optional label with such a test. Without this case, each guard keeps all the
// labels of a node in the cache.
//
// LookupTargets finds each GVK that an expression reads through a lookup() call with a literal apiVersion and kind. It
// also gives the paths that the expression reads of those objects. A call with a computed GVK reads the API, so it
// gives no target.
package celfields
