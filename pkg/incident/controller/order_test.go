package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The order of the cases of a pass", func() {
	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/no nodes
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_DeletesExpiredResource
	DescribeTable("deletes the Incident that a TTL rule matches in the first pass, with no write of the finalizer or "+
		"of a condition first",
		func(ctx SpecContext, prepare func(ctx context.Context, name string) *testingclock.FakePassiveClock) {
			name := uniqueName("order")
			clk := prepare(ctx, name)
			var counted writes

			Expect(pass(ctx, newReconciler(countWrites(cached, &counted), clk), name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
			Expect(counted.nodes.Load() + counted.finalizers.Load()).To(BeZero())
		},
		Entry("the Node does not exist", func(ctx context.Context, name string) *testingclock.FakePassiveClock {
			createIncident(ctx, name, goneNodeUID, nodeFailure(name))

			return clockAt(ctx, name, 0)
		}),
		Entry("a new Node with the same name replaced the Node",
			func(ctx context.Context, name string) *testingclock.FakePassiveClock {
				earlier := createNode(ctx, name)
				createIncident(ctx, name, earlier.UID, nodeFailure(name))
				deleteNode(ctx, name)
				Expect(createNode(ctx, name).UID).NotTo(Equal(earlier.UID))

				return clockAt(ctx, name, 0)
			}),
		Entry("the failures are resolved, and the quarantine stage lifted its quarantine",
			func(ctx context.Context, name string) *testingclock.FakePassiveClock {
				createIncident(ctx, name, createNode(ctx, name).UID, resolved(nodeFailure(name)))
				recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

				return clockAt(ctx, name, 0)
			}),
		Entry("the open Incident had no activity for the TTL",
			func(ctx context.Context, name string) *testingclock.FakePassiveClock {
				createIncident(ctx, name, createNode(ctx, name).UID, nodeFailure(name))

				return clockAt(ctx, name, testTTL)
			}),
	)
})

var _ = Describe("The watch of the Nodes", func() {
	nodeOf := func(name, uid string, conditions []corev1.NodeCondition) *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)},
			Status: corev1.NodeStatus{Conditions: conditions}}
	}
	ready := corev1.NodeCondition{Type: corev1.NodeReady, Status: corev1.ConditionTrue,
		LastHeartbeatTime: metav1.NewTime(start)}
	failed := corev1.NodeCondition{Type: "NodeFailed", Status: corev1.ConditionTrue, Reason: ReasonFailureOpen,
		Message: "Node node-1: DeviceFellOffBus", LastHeartbeatTime: metav1.NewTime(start)}

	DescribeTable("queues the Incidents of the Node by the index of nodeMeta, only when a pass can change something",
		func(ctx SpecContext, oldNode, newNode func(name string) *corev1.Node, want bool) {
			name := uniqueName("watched")
			createIncident(ctx, name, "uid-1", nodeFailure(name))
			synced(ctx, informers, name)
			q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(q.ShutDown)

			newReconciler(cached, newClock()).queueChangedNode(ctx,
				event.UpdateEvent{ObjectOld: oldNode(name), ObjectNew: newNode(name)}, q)

			if !want {
				Expect(q.Len()).To(BeZero())

				return
			}

			Expect(q.Len()).To(Equal(1))

			request, _ := q.Get()
			Expect(request).To(Equal(requestOf(name)))
		},
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a heartbeat
		Entry("a heartbeat of the kubelet",
			func(name string) *corev1.Node { return nodeOf(name, "uid-1", []corev1.NodeCondition{ready, failed}) },
			func(name string) *corev1.Node {
				beat := ready
				beat.LastHeartbeatTime = metav1.NewTime(start.Add(time.Minute))

				return nodeOf(name, "uid-1", []corev1.NodeCondition{beat, failed})
			}, false),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/the Node is created again
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/Node created again
		Entry("the Node is created again with the same name, also with the same conditions",
			func(name string) *corev1.Node { return nodeOf(name, "uid-1", []corev1.NodeCondition{ready, failed}) },
			func(name string) *corev1.Node { return nodeOf(name, "uid-2", []corev1.NodeCondition{ready, failed}) },
			true),
	)
})
