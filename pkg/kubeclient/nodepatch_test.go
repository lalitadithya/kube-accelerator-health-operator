package kubeclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// These specs run the NodePatcher on the API server of envtest, in place of the fake clientset of NVSentinel. A
// requestRecorder records its requests.

// node returns a node for the specs of the pure functions, at the resourceVersion 1.
func node(labels, annotations map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:            "node-1",
		ResourceVersion: "1",
		Labels:          labels,
		Annotations:     annotations,
	}}
}

// annotate sets one annotation of the node.
func annotate(n *corev1.Node) error {
	n.Annotations = map[string]string{"a": "1"}

	return nil
}

var _ = Describe("NodePatcher", func() {
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_CachedNode_UsesPatchAndSkipsNoOp
	It("patches the change from the cached node, and sends nothing for a change of nothing", func(ctx SpecContext) {
		current := createNode(ctx, map[string]string{"a": "1"}, nil)
		nodes, recorder := recordedNodes()

		var patcher NodePatcher

		mutate := func(node *corev1.Node) error {
			node.Labels["b"] = "2"

			return nil
		}

		changed, err := patcher.Patch(ctx, nodes, current.Name, current, mutate)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		Expect(recorder.verbs()).To(Equal([]string{"patch"}))
		Expect(recorder.patches()[0]).To(MatchJSON(`{"metadata":{"labels":{"b":"2"}}}`))

		updated := liveNode(ctx, current.Name)

		recorder.reset()
		changed, err = patcher.Patch(ctx, nodes, current.Name, updated, mutate)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeFalse())
		Expect(recorder.verbs()).To(BeEmpty())
	})

	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_NoOpBetweenWrites_KeepsReadingLiveNode
	It("keeps reading the live node after a change of nothing between two writes", func(ctx SpecContext) {
		current := createNode(ctx, nil, map[string]string{"events": "base"})
		nodes, recorder := recordedNodes()

		var patcher NodePatcher

		_, err := patcher.Patch(ctx, nodes, current.Name, current, func(node *corev1.Node) error {
			node.Annotations["events"] += "|first"

			return nil
		})
		Expect(err).NotTo(HaveOccurred())

		// The cache does not have the first write yet.
		stale := current

		recorder.reset()
		changed, err := patcher.Patch(ctx, nodes, current.Name, stale, func(*corev1.Node) error { return nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeFalse())
		Expect(recorder.verbs()).To(Equal([]string{"get"}))

		recorder.reset()
		changed, err = patcher.Patch(ctx, nodes, current.Name, stale, func(node *corev1.Node) error {
			node.Annotations["events"] += "|second"

			return nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		Expect(recorder.verbs()).To(Equal([]string{"get", "patch"}))
		Expect(liveNode(ctx, current.Name).Annotations).To(HaveKeyWithValue("events", "base|first|second"))
	})

	// DROPPED: the format sends one request in each call. A pass returns the error of a failed read, and the rate
	// limiter of its controller runs the pass again.
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_LiveReadRetriesTransientFailure
	PIt("retries a read of the live node that failed for a transient reason")

	// Another writer changes the node first, so the API server returns a conflict to the cordon.
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Conflict_RefreshesLiveNodeBeforeRetry
	It("reads the live node after a conflict, and runs mutate on it again", func(ctx SpecContext) {
		cached := createNode(ctx, map[string]string{"cached": "true"}, nil)
		writeNode(ctx, cached.Name, `{"metadata":{"labels":{"concurrent":"preserved"}}}`)
		nodes, recorder := recordedNodes()

		var (
			patcher NodePatcher
			seen    []map[string]string
		)

		mutate := func(node *corev1.Node) error {
			seen = append(seen, maps.Clone(node.Labels))
			node.Labels["desired"] = "true"
			node.Spec.Unschedulable = true

			return nil
		}

		// The format: the conflict fails the patch, and the next Patch reads the live node and runs mutate on it.
		changed, err := patcher.Patch(ctx, nodes, cached.Name, cached, mutate)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(changed).To(BeFalse())

		changed, err = patcher.Patch(ctx, nodes, cached.Name, cached, mutate)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		Expect(recorder.verbs()).To(Equal([]string{"patch", "get", "patch"}))
		Expect(seen).To(HaveLen(2))
		Expect(seen[1]).To(HaveKeyWithValue("concurrent", "preserved"), "the next patch runs mutate on the live node")

		updated := liveNode(ctx, cached.Name)
		Expect(updated.Labels).To(HaveKeyWithValue("concurrent", "preserved"))
		Expect(updated.Labels).To(HaveKeyWithValue("desired", "true"))
		Expect(updated.Spec.Unschedulable).To(BeTrue())
	})

	DescribeTable("puts the resourceVersion in each patch of a Versioned patcher",
		func(ctx SpecContext, versioned bool, mutate func(*corev1.Node) error, want string) {
			cached := createNode(ctx, nil, nil)
			nodes, recorder := recordedNodes()
			patcher := NodePatcher{Versioned: versioned}

			_, err := patcher.Patch(ctx, nodes, cached.Name, cached, mutate)
			Expect(err).NotTo(HaveOccurred())

			if want == "" {
				Expect(recorder.verbs()).To(BeEmpty(), "a change of nothing must not cost an API call")

				return
			}

			Expect(recorder.patches()).To(HaveLen(1))
			Expect(recorder.patches()[0]).To(MatchJSON(strings.ReplaceAll(want, "$RV", cached.ResourceVersion)))
		},
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Versioned_EachPatchCarriesTheVersion/an annotation of a Versioned patcher
		Entry("an annotation of a Versioned patcher", true, annotate,
			`{"metadata":{"annotations":{"a":"1"},"resourceVersion":"$RV"}}`),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Versioned_EachPatchCarriesTheVersion/an annotation
		Entry("an annotation", false, annotate, `{"metadata":{"annotations":{"a":"1"}}}`),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Versioned_EachPatchCarriesTheVersion/no change of a Versioned patcher
		Entry("no change of a Versioned patcher", true, func(*corev1.Node) error { return nil }, ""),
	)

	// Patch must report the error of the context, and never run mutate on a node that it did not read.
	DescribeTable("reports a request that the context interrupted",
		func(ctx SpecContext, want error, verb string) {
			cached := createNode(ctx, map[string]string{"a": "1"}, nil)

			// A pending write makes Patch read the live node, so the read comes before any mutation.
			var patcher NodePatcher
			patcher.pendingVersions.Store(cached.Name, "unobserved")

			requestCtx, interrupt := interruptingContext(ctx, want, verb)
			if verb == "get" {
				interrupt()
			}

			mutations := 0

			changed, err := patcher.Patch(requestCtx, env.Clientset.CoreV1().Nodes(), cached.Name, cached,
				func(node *corev1.Node) error {
					mutations++

					Expect(node).NotTo(BeNil(), "mutate must never receive an unread node")

					if verb == "patch" {
						interrupt()
					}

					node.Labels["b"] = "2"

					return nil
				})
			Expect(err).To(MatchError(want))
			Expect(changed).To(BeFalse())

			if verb == "get" {
				Expect(mutations).To(BeZero())
			} else {
				Expect(mutations).To(Equal(1))
			}

			Expect(liveNode(ctx, cached.Name).Labels).NotTo(HaveKey("b"))
		},
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_InterruptedRequest_ReportsError/cancelled/get
		Entry("cancelled, at the read", context.Canceled, "get"),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_InterruptedRequest_ReportsError/cancelled/patch
		Entry("cancelled, at the patch", context.Canceled, "patch"),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_InterruptedRequest_ReportsError/deadline exceeded/get
		Entry("past its deadline, at the read", context.DeadlineExceeded, "get"),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_InterruptedRequest_ReportsError/deadline exceeded/patch
		Entry("past its deadline, at the patch", context.DeadlineExceeded, "patch"),
	)

	// DROPPED: the format sends one request in each call. A pass returns the error of a request that lost its
	// connection, and the rate limiter of its controller runs the pass again.
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_ConnectionReset_RetriesAndSucceeds/get
	PIt("retries a read of the live node after the connection was reset, and succeeds")
	// DROPPED: as the spec above, for the patch.
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_ConnectionReset_RetriesAndSucceeds/patch
	PIt("retries a patch after the connection was reset, and succeeds")

	// envtest cannot lose a response, so another writer cordons the node before the first patch. That gives the same
	// conflict, and a live read that finds the cordon applied.
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_LostCordonResponse_NextCurrentReadsLiveNode
	It("reads the live node at the next decision after a conflict with its cordon", func(ctx SpecContext) {
		cached := createNode(ctx, nil, nil)
		nodes, recorder := recordedNodes()

		var patcher NodePatcher

		attempts := 0

		changed, err := patcher.Patch(ctx, nodes, cached.Name, cached, func(node *corev1.Node) error {
			attempts++

			if attempts == 1 {
				writeNode(ctx, cached.Name, `{"spec":{"unschedulable":true}}`)
			}

			node.Spec.Unschedulable = true

			return nil
		})
		// The format: the conflict fails the patch with no second attempt, and the next decision reads the cordon.
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(changed).To(BeFalse())
		Expect(attempts).To(Equal(1))
		Expect(recorder.patches()).To(HaveLen(1))
		Expect(recorder.patches()[0]).To(ContainSubstring(`"resourceVersion":"`+cached.ResourceVersion+`"`),
			"a cordon must carry the resourceVersion it was computed from")

		recorder.reset()
		current, err := patcher.Current(ctx, nodes, cached.Name, cached)
		Expect(err).NotTo(HaveOccurred())
		Expect(current.Spec.Unschedulable).To(BeTrue(), "the decision after a lost response must see the cordon")
		Expect(recorder.verbs()).To(Equal([]string{"get"}))
	})

	DescribeTable("sends one patch for each call, and reads the live node at the next call after a patch that can land",
		func(ctx SpecContext, mutate func(*corev1.Node), wantErr func(error) bool, readsLive bool) {
			cached := createNode(ctx, nil, nil)
			if readsLive {
				writeNode(ctx, cached.Name, `{"metadata":{"annotations":{"moved":"on"}}}`)
			}

			nodes, recorder := recordedNodes()
			patcher := NodePatcher{FieldManager: "quarantine"}

			_, err := patcher.Patch(ctx, nodes, cached.Name, cached, func(node *corev1.Node) error {
				mutate(node)

				return nil
			})
			Expect(wantErr(err)).To(BeTrue(), "error: %v", err)
			Expect(recorder.verbs()).To(Equal([]string{"patch"}), "a failed patch is not sent again")

			recorder.reset()
			_, err = patcher.Current(ctx, nodes, cached.Name, cached)
			Expect(err).NotTo(HaveOccurred())

			if readsLive {
				Expect(recorder.verbs()).To(Equal([]string{"get"}))
			} else {
				Expect(recorder.verbs()).To(BeEmpty(), "a refused patch did not land, so the cache is current")
			}
		},
		Entry("a cordon that conflicts with a newer node", func(node *corev1.Node) { node.Spec.Unschedulable = true },
			apierrors.IsConflict, true),
		Entry("a taint that the API server refuses", func(node *corev1.Node) {
			node.Spec.Taints = []corev1.Taint{{Key: "bad", Effect: "SomeInvalidEffect"}}
		}, apierrors.IsInvalid, false),
	)

	It("patches with its field manager", func(ctx SpecContext) {
		cached := createNode(ctx, nil, nil)
		nodes, recorder := recordedNodes()
		patcher := NodePatcher{FieldManager: "quarantine"}

		_, err := patcher.Patch(ctx, nodes, cached.Name, cached, func(node *corev1.Node) error {
			node.Spec.Unschedulable = true

			return nil
		})
		Expect(err).NotTo(HaveOccurred())

		Expect(recorder.queries()).To(ConsistOf(ContainSubstring("fieldManager=quarantine")))
	})

	Describe("Current", func() {
		// A cache at the live resourceVersion confirms the pending write, also when another writer moved the node past
		// it.
		DescribeTable("confirms a pending write with a read of the live node",
			func(ctx SpecContext, cachedAt string, newerMark bool, secondGets int) {
				live := createNode(ctx, map[string]string{"state": "live"}, nil)
				earlierVersion := live.ResourceVersion

				if cachedAt == "behind" {
					live = writeNode(ctx, live.Name, `{"metadata":{"annotations":{"moved":"on"}}}`)
				}

				cached := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
					Name:   live.Name,
					Labels: map[string]string{"state": "cached"},
				}}

				switch cachedAt {
				case "live":
					cached.ResourceVersion = live.ResourceVersion
				case "behind":
					cached.ResourceVersion = earlierVersion
				}

				nodes, recorder := recordedNodes()

				var patcher NodePatcher
				patcher.pendingVersions.Store(cached.Name, "written")

				if newerMark {
					recorded := false
					recorder.beforeGet = func() {
						if !recorded {
							// Another Patch records a newer write while this read is in flight.
							patcher.pendingVersions.Store(cached.Name, "newer")
							recorded = true
						}
					}
				}

				current, err := patcher.Current(ctx, nodes, cached.Name, cached)
				Expect(err).NotTo(HaveOccurred())
				Expect(current.Labels).To(HaveKeyWithValue("state", "live"),
					"a pending write must be confirmed with a live read")

				if newerMark {
					written, _ := patcher.pendingVersions.Load(cached.Name)
					Expect(written).To(Equal("newer"), "the live read confirms only the write it was made for")
				}

				recorder.reset()
				current, err = patcher.Current(ctx, nodes, cached.Name, cached)
				Expect(err).NotTo(HaveOccurred())
				Expect(recorder.verbs()).To(HaveLen(secondGets))

				if secondGets == 0 {
					Expect(current).To(BeIdenticalTo(cached), "a cleared pending write must leave reads on the cache")
				}
			},
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_LiveReadAtCachedVersionClearsPendingWrite/a cache at the live version clears the pending write
			Entry("a cache at the live version clears the pending write", "live", false, 0),
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_LiveReadAtCachedVersionClearsPendingWrite/a cache behind the live version keeps the pending write
			Entry("a cache behind the live version keeps the pending write", "behind", false, 1),
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_LiveReadAtCachedVersionClearsPendingWrite/a write recorded during the live read is kept
			Entry("a write recorded during the live read is kept", "live", true, 1),
			// The API server never serves an empty resourceVersion, so only the cache has one here: the spec below
			// checks two empty versions.
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_LiveReadAtCachedVersionClearsPendingWrite/an empty resourceVersion confirms nothing
			Entry("an empty resourceVersion confirms nothing", "empty", false, 1),
		)

		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_LiveReadAtCachedVersionClearsPendingWrite/an empty resourceVersion confirms nothing
		It("does not take two empty resourceVersions for the same version", func() {
			Expect(cacheAtVersion(&corev1.Node{}, "")).To(BeFalse())
		})

		DescribeTable("reads the node only for a write that is not in the cache yet",
			func(ctx SpecContext, writeFirst, cacheHasWrite, noCache, expectGet bool, expectLabel string) {
				created := createNode(ctx, map[string]string{"state": "cached"}, nil)
				cached := created
				nodes, recorder := recordedNodes()

				var patcher NodePatcher

				if writeFirst {
					// The cache keeps the node from before the write.
					_, err := patcher.Patch(ctx, nodes, created.Name, created, func(node *corev1.Node) error {
						node.Labels["state"] = "written"

						return nil
					})
					Expect(err).NotTo(HaveOccurred())
				}

				if cacheHasWrite {
					cached = liveNode(ctx, created.Name)
				}

				if noCache {
					cached = nil
				}

				recorder.reset()
				current, err := patcher.Current(ctx, nodes, created.Name, cached)
				Expect(err).NotTo(HaveOccurred())
				Expect(current.Labels).To(HaveKeyWithValue("state", expectLabel))

				if !expectGet {
					Expect(recorder.verbs()).To(BeEmpty(), "the cached node must be returned without an API call")
					Expect(current).To(BeIdenticalTo(cached))

					return
				}

				Expect(recorder.verbs()).To(Equal([]string{"get"}))
			},
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_ReadsNodeOnlyForWriteNotInCache/without a write, the cached node is returned
			Entry("without a write, the cached node is returned", false, false, false, false, "cached"),
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_ReadsNodeOnlyForWriteNotInCache/a write not yet in the cache reads the node
			Entry("a write not yet in the cache reads the node", true, false, false, true, "written"),
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_ReadsNodeOnlyForWriteNotInCache/a write already in the cache returns the cached node
			Entry("a write already in the cache returns the cached node", true, true, false, false, "written"),
			// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodePatcher_Current_ReadsNodeOnlyForWriteNotInCache/without a cache, the node is read
			Entry("without a cache, the node is read", false, false, true, true, "cached"),
		)
	})
})

// interruptingContext returns the context of the requests of a spec, and a function that interrupts it with want: it
// cancels the context, or waits for the deadline. A deadline for the patch leaves time for the read before it.
func interruptingContext(parent context.Context, want error, verb string) (context.Context, func()) {
	if errors.Is(want, context.Canceled) {
		ctx, cancel := context.WithCancel(parent)
		DeferCleanup(cancel)

		return ctx, cancel
	}

	if verb == "get" {
		ctx, cancel := context.WithDeadline(parent, time.Now().Add(-time.Second))
		DeferCleanup(cancel)

		return ctx, func() {}
	}

	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	DeferCleanup(cancel)

	return ctx, func() { <-ctx.Done() }
}

// urlError wraps err as client-go returns a request that failed below HTTP.
func urlError(err error) error {
	return &url.Error{Op: "Patch", URL: "https://10.0.0.1:443/api/v1/nodes/node-1", Err: err}
}

var errConnectionReset = urlError(&net.OpError{
	Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET},
})

var errAny = errors.New("any error")

var _ = Describe("IsRetryableNodePatchError", func() {
	nodes := schema.GroupResource{Resource: "nodes"}

	DescribeTable("retries the transient failures only",
		func(err error, want bool) {
			// Patch wraps the error of the client before it checks the error.
			Expect(IsRetryableNodePatchError(fmt.Errorf("patch node %q: %w", "node-1", err))).To(Equal(want))
		},
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/conflict
		Entry("conflict", apierrors.NewConflict(nodes, "node-1", errAny), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/server timeout
		Entry("server timeout", apierrors.NewServerTimeout(nodes, "patch", 1), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/too many requests
		Entry("too many requests", apierrors.NewTooManyRequests("try again", 1), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/timeout
		Entry("timeout", apierrors.NewTimeoutError("request timed out", 1), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/service unavailable
		Entry("service unavailable", apierrors.NewServiceUnavailable("restarting"), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/connection reset
		Entry("connection reset", errConnectionReset, true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/connection refused
		Entry("connection refused", urlError(&net.OpError{
			Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED},
		}), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/connection closed over HTTP/1.1
		Entry("connection closed over HTTP/1.1", urlError(io.EOF), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/connection closed over HTTP/2
		Entry("connection closed over HTTP/2", urlError(io.ErrUnexpectedEOF), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/connection closed after GOAWAY
		Entry("connection closed after GOAWAY", urlError(errors.New(
			`http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=NO_ERROR, debug=""`)), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/HTTP/2 health check failed
		Entry("HTTP/2 health check failed", urlError(errors.New("http2: client connection lost")), true),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/not found
		Entry("not found", apierrors.NewNotFound(nodes, "node-1"), false),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/invalid
		Entry("invalid", apierrors.NewInvalid(schema.GroupKind{Kind: "Node"}, "node-1", nil), false),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/forbidden
		Entry("forbidden", apierrors.NewForbidden(nodes, "node-1", errAny), false),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/request cancelled
		Entry("request cancelled", urlError(context.Canceled), false),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/request deadline exceeded
		Entry("request deadline exceeded", urlError(context.DeadlineExceeded), false),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestIsRetryableNodePatchError_RetriesTransientFailuresOnly/rate limiter cancelled
		Entry("rate limiter cancelled",
			fmt.Errorf("client rate limiter Wait returned an error: %w", context.Canceled), false),
	)
})

var _ = Describe("NodeMergePatch", func() {
	resourceVersionOriginal := node(nil, nil)
	resourceVersionOriginal.ResourceVersion = "42"
	resourceVersionModified := resourceVersionOriginal.DeepCopy()
	resourceVersionModified.Spec.Unschedulable = true

	projected := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:            "node-1",
		ResourceVersion: "1",
		Labels:          map[string]string{"gpu": "true"},
		Annotations:     map[string]string{"kept": "yes"},
	}}
	projectedModified := projected.DeepCopy()
	projectedModified.Labels["driver.installed"] = "true"

	specOriginal := node(nil, nil)
	specModified := specOriginal.DeepCopy()
	specModified.Spec.Unschedulable = true
	specModified.Spec.Taints = []corev1.Taint{{Key: "held", Effect: corev1.TaintEffectNoSchedule}}

	DescribeTable("returns the patch of the change",
		func(original, modified *corev1.Node, expected string, excluded []string) {
			patch, err := NodeMergePatch(original, modified)
			Expect(err).NotTo(HaveOccurred())

			if expected == "" {
				Expect(patch).To(BeNil(), "equivalent nodes must not cost an API call")

				return
			}

			Expect(patch).To(MatchJSON(expected))

			for _, field := range excluded {
				Expect(string(patch)).NotTo(ContainSubstring(field))
			}
		},
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/no change produces no patch
		Entry("no change produces no patch",
			node(map[string]string{"a": "1"}, map[string]string{"b": "2"}),
			node(map[string]string{"a": "1"}, map[string]string{"b": "2"}), "", nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/adds a label
		Entry("adds a label",
			node(map[string]string{"a": "1"}, nil),
			node(map[string]string{"a": "1", "b": "2"}, nil),
			`{"metadata":{"labels":{"b":"2"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/changes a label without mentioning the others
		Entry("changes a label without mentioning the others",
			node(map[string]string{"a": "1", "b": "2"}, nil),
			node(map[string]string{"a": "9", "b": "2"}, nil),
			`{"metadata":{"labels":{"a":"9"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/removes a label with an explicit null
		Entry("removes a label with an explicit null",
			node(map[string]string{"a": "1", "b": "2"}, nil),
			node(map[string]string{"a": "1"}, nil),
			`{"metadata":{"labels":{"b":null}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/adds an annotation
		Entry("adds an annotation",
			node(nil, nil),
			node(nil, map[string]string{"bootstrap": "true"}),
			`{"metadata":{"annotations":{"bootstrap":"true"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/carries labels and annotations in a single patch
		Entry("carries labels and annotations in a single patch",
			node(map[string]string{"a": "1"}, nil),
			node(map[string]string{"a": "2"}, map[string]string{"bootstrap": "true"}),
			`{"metadata":{"annotations":{"bootstrap":"true"},"labels":{"a":"2"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/a nil map and an empty map are the same thing
		Entry("a nil map and an empty map are the same thing",
			node(nil, nil),
			node(map[string]string{}, map[string]string{}), "", nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/sets a label onto a node that had none
		Entry("sets a label onto a node that had none",
			node(nil, nil),
			node(map[string]string{"a": "1"}, nil),
			`{"metadata":{"labels":{"a":"1"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/spec change includes original resource version
		Entry("spec change includes original resource version",
			resourceVersionOriginal, resourceVersionModified,
			`{"metadata":{"resourceVersion":"42"},"spec":{"unschedulable":true}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/projected fields remain absent
		Entry("projected fields remain absent",
			projected, projectedModified,
			`{"metadata":{"labels":{"driver.installed":"true"}}}`, []string{"annotations", "spec"}),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/sets spec fields
		Entry("sets spec fields",
			specOriginal, specModified,
			`{"metadata":{"resourceVersion":"1"},"spec":{"taints":[{"key":"held","effect":"NoSchedule"}],"unschedulable":true}}`,
			nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/clears spec fields
		Entry("clears spec fields",
			specModified, specOriginal,
			`{"metadata":{"resourceVersion":"1"},"spec":{"taints":null,"unschedulable":null}}`, nil),
	)
})
