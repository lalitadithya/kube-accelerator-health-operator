// Command node-agent runs on each node, and writes the devices of each pod of the node to the annotation of the pod. It
// also relays the incidents of the checks of the node from a unix socket to the apiserver.
//
// The blank import of package logfields registers the JSON log format, with the module and the version on each line.
package main
