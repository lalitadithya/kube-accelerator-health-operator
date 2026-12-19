package grpcauth

// This file is the authorization of the reports: which nodes a caller may report for. It ports the node binding of
// the platform connector of NVSentinel. The node of an incident goes as it is to the quarantine, the drain and the
// remediation of that node. A caller that names the wrong node can make the pipeline cordon, drain and reboot that
// node. Thus the interceptor checks the node of each incident against the caller, before the handler.

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// NodesOf returns the nodes that a request reports for, from the request message, in order and with no repeat. An
// error refuses the request with InvalidArgument. The incident service gives it for its batches.
type NodesOf func(req any) ([]string, error)

// NodeUIDs gives the UID of a Node. It reads the cache of a metadata informer of the Nodes, so that the authorization
// of a request makes no call to the kube-apiserver. It reads the kube-apiserver only when the cache does not have the
// Node with the UID of the token: a new Node that the informer did not get yet, a Node that changed, or a cache that
// did not sync yet.
type NodeUIDs struct {
	lister cache.GenericLister
	synced cache.InformerSynced
	reader client.Reader
}

// NewNodeUIDs returns the NodeUIDs of the cache of lister, which has the metadata of the Nodes, and of reader. A nil
// lister always reads the kube-apiserver.
func NewNodeUIDs(lister cache.GenericLister, synced cache.InformerSynced, reader client.Reader) *NodeUIDs {
	return &NodeUIDs{lister: lister, synced: synced, reader: reader}
}

// cached returns the UID of the Node in the cache, and reports whether the synced cache has the Node.
func (n *NodeUIDs) cached(name string) (types.UID, bool) {
	if n.lister == nil || n.synced == nil || !n.synced() {
		return "", false
	}

	object, err := n.lister.Get(name)
	if err != nil {
		return "", false
	}

	metadata, ok := object.(metav1.Object)
	if !ok {
		return "", false
	}

	return metadata.GetUID(), true
}

// read reads the UID of the Node from the kube-apiserver, with no spec and no status. It reports false when the Node
// does not exist.
func (n *NodeUIDs) read(ctx context.Context, name string) (types.UID, bool, error) {
	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	err := n.reader.Get(ctx, client.ObjectKey{Name: name}, metadata)

	switch {
	case apierrors.IsNotFound(err):
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("failed to read the Node %q: %w", name, err)
	}

	return metadata.UID, true, nil
}

// uid returns the UID of the Node, and reports whether the Node exists. The cache answers when it has the Node with
// want, the UID of the token. Else the kube-apiserver answers.
func (n *NodeUIDs) uid(ctx context.Context, name string, want types.UID) (types.UID, bool, error) {
	if uid, ok := n.cached(name); ok && uid == want {
		return uid, true, nil
	}

	return n.read(ctx, name)
}

// NewAuthorizationInterceptor returns an interceptor of the method that authorizes the caller in the context for the
// nodes of the request. It runs after the authentication. A privileged caller may report for each node, with the token
// of a scheduled pod (see requireAttestedOrigin). Each other caller is node-local: its token must name the node of its
// pod and the UID of that node. Each incident must be of that node, and the Node must have that UID. Else the request
// is PermissionDenied for the full batch, and the handler does not run. Other methods go to the handler.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.intercept
func NewAuthorizationInterceptor(method string, nodesOf NodesOf, uids *NodeUIDs) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != method {
			return handler(ctx, req)
		}

		caller := CallerFromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "the request has no authenticated caller")
		}

		nodes, err := nodesOf(req)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		if err := authorizeNodes(caller, nodes); err != nil {
			return nil, err
		}

		if err := authorizeNodeUID(ctx, caller, uids); err != nil {
			return nil, err
		}

		return handler(ctx, req)
	}
}

// authorizeNodes checks the nodes of a request against the caller, with no read.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.validateBatch
func authorizeNodes(caller *Caller, nodes []string) error {
	if caller.Privileged {
		return requireAttestedOrigin(caller)
	}

	if caller.NodeName == "" || caller.NodeUID == "" {
		return status.Errorf(codes.PermissionDenied, "the caller %q is not privileged, and its token names no node: a "+
			"node-local caller must send the token of a pod on its node, and only a privileged service account may "+
			"report for each node", caller.Username)
	}

	for _, node := range nodes {
		if node != caller.NodeName {
			return status.Errorf(codes.PermissionDenied, "the caller %q may report only for the node %q of its token, "+
				"not for %q: only a privileged service account may report for other nodes", caller.Username,
				caller.NodeName, node)
		}
	}

	return nil
}

// requireAttestedOrigin refuses a privileged caller whose token the kube-apiserver did not bind to a scheduled pod. A
// privileged caller can make the pipeline cordon, drain and reboot each node. Thus its token must trace to a pod that
// runs on a node:
//   - a token with no pod, such as the token of `kubectl create token` with no bound object, can come from anywhere.
//     This is true for its whole lifetime;
//   - a token of a pod with no node names no node. A pod that never gets a node is easy to make, for example with a
//     node selector that no node matches.
//
// The messages are those of NVSentinel.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.requireAttestedOrigin
func requireAttestedOrigin(caller *Caller) error {
	if caller.PodUID == "" {
		return status.Errorf(codes.PermissionDenied,
			"service account %q may name other nodes only with a pod-bound token; "+
				"this credential has no pod binding (a token minted outside a pod cannot be traced to one)",
			caller.Username)
	}

	if caller.NodeName == "" {
		return status.Errorf(codes.PermissionDenied,
			"service account %q may name other nodes only with a token bound to a scheduled pod; "+
				"this credential carries no node claim", caller.Username)
	}

	return nil
}

// authorizeNodeUID checks that the Node of a node-local caller has the UID of its token. After the delete of a Node,
// a new Node can have the same name but another UID. A token of a pod of the old Node then cannot report for the new
// Node. A Node that does not exist is PermissionDenied too.
func authorizeNodeUID(ctx context.Context, caller *Caller, uids *NodeUIDs) error {
	if caller.Privileged {
		return nil
	}

	uid, found, err := uids.uid(ctx, caller.NodeName, types.UID(caller.NodeUID))

	switch {
	case err != nil:
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}

		return status.Errorf(codes.Unavailable, "failed to read the Node of the caller: %v", err)
	case !found:
		return status.Errorf(codes.PermissionDenied, "the Node %q of the token of the caller %q does not exist",
			caller.NodeName, caller.Username)
	case uid != types.UID(caller.NodeUID):
		return status.Errorf(codes.PermissionDenied, "the token of the caller %q is for the Node %q with the UID %s, "+
			"but that Node has the UID %s", caller.Username, caller.NodeName, caller.NodeUID, uid)
	}

	return nil
}
