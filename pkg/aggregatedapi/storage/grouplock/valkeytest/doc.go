// Package valkeytest gives the tests a Valkey server in a container, which the package starts with the docker CLI.
//
// Valkey never runs on the host. The server keeps no data on disk, and the container ends with the suite. The
// container has Label, and Stop removes it by its name. The server refuses each command of a client with no Password.
// With Options.TLSDir, the server accepts only TLS connections, with the certificate of that folder.
//
// Down stops the server in its container, so that its address refuses each connection. Up starts the server again at
// the same address, with no data, as after a crash. Pause freezes the server, so that it answers no command until
// Unpause.
package valkeytest
