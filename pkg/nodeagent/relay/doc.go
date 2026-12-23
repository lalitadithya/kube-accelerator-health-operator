// Package relay serves the incident gRPC API to the checks of the node on a unix socket, and relays each call to the
// apiserver.
//
// The socket is a file in a folder of the host, as for the platform connector of NVSentinel in its DaemonSet mode. At
// the start, the relay removes the socket file of an earlier process. The socket has the mode 0666, because the checks
// run with many user IDs. At the stop, the calls in flight have stopTimeout (10 seconds) to end. Then the listener
// closes, and removes the socket file.
//
// A caller sends no token. The relay calls the apiserver over TLS with the token of the node-agent pod, and sends no
// node in the metadata. Thus the node and the agent of each impact come from that token. The relay refuses with
// PermissionDenied a call whose metadata names another node. It records no span, but passes the W3C trace context of
// the caller to the apiserver.
//
// With InfoOnly, the relay sets the status of each incident to INFO, so the pipeline acts on no relayed incident. The
// relay does not try a call again: the caller gets the code of the apiserver, also Unavailable.
package relay
