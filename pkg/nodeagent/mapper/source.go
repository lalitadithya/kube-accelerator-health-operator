package mapper

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
)

// firstBackoff is the wait after the first failed list of the kubelet, as after the first failed pass of a controller.
const firstBackoff = 5 * time.Millisecond

// Source lists the pods of the node from the kubelet each period, and queues each pod: it does no other work.
// NVSentinel: pod-device-mapper/main.go: pollPodDevices
type Source struct {
	// kubeletHTTPSClient lists the pods of the node.
	kubeletHTTPSClient *kubeletHTTPSClient
	// period is the time from the start of a list that succeeds to the start of the next list.
	period time.Duration
	// ready is true when the last list of the kubelet succeeded.
	ready atomic.Bool
}

// NewSource returns the source of the pods of the kubelet at url, which sends the token of tokenFile, each period.
// NVSentinel: pod-device-mapper/main.go: runMapper
func NewSource(url, tokenFile string, period time.Duration) *Source {
	return &Source{kubeletHTTPSClient: newKubeletHTTPSClient(url, tokenFile), period: period}
}

// Start starts the lists of the pods of the kubelet, which queue each pod, until ctx ends.
func (s *Source) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[KubeletPod]) error {
	go s.run(ctx, queue)

	return nil
}

// run starts a list each period as a ticker does, and again after a backoff when a list fails, until ctx ends.
// NVSentinel: pod-device-mapper/main.go: pollPodDevices
func (s *Source) run(ctx context.Context, queue workqueue.TypedRateLimitingInterface[KubeletPod]) {
	initial := wait.Backoff{
		Duration: firstBackoff,
		Factor:   2,
		Steps:    math.MaxInt32,
		Cap:      s.period,
	}
	backoff := initial

	for {
		listStart := time.Now()

		err := s.queuePods(ctx, queue)
		if ctx.Err() != nil {
			return
		}

		s.ready.Store(err == nil)

		var delay time.Duration

		if err != nil {
			readFailures.Inc()

			delay = backoff.Step()
			klog.FromContext(ctx).Error(err, "Could not list the pods of the kubelet, retrying after a backoff",
				"backoff", delay)
		} else {
			lastReadSuccess.SetToCurrentTime()

			backoff = initial
			delay = s.period - time.Since(listStart)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// queuePods lists the pods of the kubelet in two thirds of the period, and queues each of them.
// NVSentinel: pod-device-mapper/pkg/mapper/mapper.go: podDeviceMapper.UpdatePodDevicesAnnotations
func (s *Source) queuePods(ctx context.Context, queue workqueue.TypedRateLimitingInterface[KubeletPod]) error {
	listCtx, cancel := context.WithTimeout(ctx, s.period*2/3)
	defer cancel()

	pods, err := s.kubeletHTTPSClient.ListPods(listCtx)
	if err != nil {
		return fmt.Errorf("failed to list the pods of the kubelet: %w", err)
	}

	for _, pod := range pods {
		queue.Add(pod)
	}

	logger := klog.FromContext(ctx)
	logger.V(4).Info("Queued the pods of the kubelet", "pods", len(pods))

	return nil
}

// checkReady returns an error until a list of the kubelet succeeds, and after each list that fails.
func (s *Source) checkReady(*http.Request) error {
	if !s.ready.Load() {
		return errors.New("no list of the kubelet succeeded since the start or since the last failure")
	}

	return nil
}
