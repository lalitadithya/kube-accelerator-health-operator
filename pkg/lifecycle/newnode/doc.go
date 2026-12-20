// Package newnode implements the new node controller of the lifecycle stage.
//
// The controller ports the node-validation controller of the lifecycle-manager of NVSentinel. The full controller puts
// the nodes that join the cluster into batches, and creates a ValidationRequest for each batch. This scaffold only logs
// the Nodes that join the cluster.
//
// Only a Node that the watch adds after the start queues a request. The Nodes of the initial list, and the changes of
// the Nodes, queue nothing.
package newnode
