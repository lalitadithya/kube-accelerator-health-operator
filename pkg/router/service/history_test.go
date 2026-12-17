package service

import (
	"context"
	"net"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/history"
)

// historyOptions are the options of the history of the specs. One worker sends all the reports in the order of its
// queue.
var historyOptions = history.Options{QPS: 100, Burst: 100, QueueSize: 100, Workers: 1, Timeout: 10 * time.Second,
	CacheSize: 100}

// newHistory returns a sender of the history with the client configuration of the library and the options.
func newHistory(config *rest.Config, opts history.Options) *history.Sender {
	GinkgoHelper()

	sender, err := history.NewSender(config, opts)
	Expect(err).NotTo(HaveOccurred())

	return sender
}

// runHistory returns a sender of the history, as newHistory does, and runs it until the end of the spec.
func runHistory(config *rest.Config, opts history.Options) *history.Sender {
	GinkgoHelper()

	sender := newHistory(config, opts)
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(finished)

		Expect(sender.Run(ctx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(finished).Should(BeClosed())
	})

	return sender
}

// libraryHas returns a function that reports whether the library has the report of the incident, with the name that
// the library gives to it.
func libraryHas(ctx context.Context, incident *incidentv1.Incident) func() bool {
	GinkgoHelper()

	spec, err := convert.IncidentReportSpec(incident)
	Expect(err).NotTo(HaveOccurred())

	hash, err := v1alpha1.Hash(&spec)
	Expect(err).NotTo(HaveOccurred())

	return func() bool {
		_, err := reports.Get(ctx, hash[:v1alpha1.NameLength], &metav1.GetOptions{})

		return err == nil
	}
}

// unreachable returns the client configuration of the history for a library at a new address. With listen false,
// nothing listens at the address: the library is down. With listen true, a listener accepts no connection: the TCP
// connection waits in its backlog, and the TLS handshake gets no reply. The library does not answer.
func unreachable(ctx context.Context, listen bool) *rest.Config {
	GinkgoHelper()

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	if listen {
		DeferCleanup(listener.Close)
	} else {
		Expect(listener.Close()).To(Succeed())
	}

	config := rest.CopyConfig(historyConfig)
	config.Host = "https://" + listener.Addr().String()

	return config
}

var _ = Describe("The history of the router", func() {
	It("sends each incident of a node to the library after the write of its Incident", func(ctx SpecContext) {
		name := uniqueName("history")
		createNode(ctx, name)
		cleanupIncident(name)

		incidents := []*incidentv1.Incident{failure(name, "DeviceFellOffBus"), failure(name, "GpuXidError")}

		Expect(report(ctx, NewIncidentService(env.Client, runHistory(historyConfig, historyOptions)),
			incidents...)).To(Succeed())
		Expect(getIncident(ctx, name).Spec.Incidents[0].Impact[0].Reasons).To(ConsistOf("DeviceFellOffBus",
			"GpuXidError"))

		for _, incident := range incidents {
			Eventually(ctx, libraryHas(ctx, incident)).Should(BeTrue())
		}
	})

	// The Incident has no measurements, so a new measurement changes nothing in the Incident. It is a new report for
	// the library. The library, not the Incident, drops a heartbeat.
	It("sends the incidents of a batch that changes nothing in the Incident", func(ctx SpecContext) {
		name := uniqueName("unchanged")
		createNode(ctx, name)
		cleanupIncident(name)

		s := NewIncidentService(env.Client, runHistory(historyConfig, historyOptions))
		Expect(report(ctx, s, failure(name, "GpuXidError"))).To(Succeed())

		version := getIncident(ctx, name).ResourceVersion

		xid, err := anypb.New(wrapperspb.Int64(79))
		Expect(err).NotTo(HaveOccurred())

		withXID := failure(name, "GpuXidError")
		withXID.Measurements = map[string]*anypb.Any{"xid": xid}

		Expect(report(ctx, s, withXID)).To(Succeed())
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		Eventually(ctx, libraryHas(ctx, withXID)).Should(BeTrue())
	})

	// Report writes the nodes in the order of their names, and stops at the first write that fails. The plugin sends
	// the batch again.
	It("sends nothing for a node whose write fails, and sends the incidents of the nodes before it",
		func(ctx SpecContext) {
			suffix := utilrand.String(6)
			written, missing := "history-a-"+suffix, "history-b-"+suffix
			createNode(ctx, written)
			cleanupIncident(written)
			cleanupIncident(missing)

			s := NewIncidentService(env.Client, runHistory(historyConfig, historyOptions))
			Expect(report(ctx, s, failure(written, "DeviceFellOffBus"), failure(missing, "DeviceFellOffBus"))).
				To(beUnavailable("the Node does not exist"))

			// The worker sends the reports in the order of its queue. When the library has a later report, it has
			// each report that came before it.
			later := failure(written, "GpuXidError")
			Expect(report(ctx, s, later)).To(Succeed())
			Eventually(ctx, libraryHas(ctx, later)).Should(BeTrue())

			Expect(libraryHas(ctx, failure(written, "DeviceFellOffBus"))()).To(BeTrue())
			Expect(libraryHas(ctx, failure(missing, "DeviceFellOffBus"))()).To(BeFalse())
		})

	// The sender does not run, so its queue stays full. The history counts the drops (pkg/router/history).
	It("replies when the queue of the history is full, and writes the Incident", func(ctx SpecContext) {
		name := uniqueName("full")
		createNode(ctx, name)
		cleanupIncident(name)

		opts := historyOptions
		opts.QueueSize = 1
		s := NewIncidentService(env.Client, newHistory(historyConfig, opts))

		Expect(report(ctx, s, failure(name, "Reason0"), failure(name, "Reason1"), failure(name, "Reason2"))).
			To(Succeed())
		Expect(getIncident(ctx, name).Spec.Incidents[0].Impact[0].Reasons).To(ConsistOf("Reason0", "Reason1",
			"Reason2"))
	})

	// A send of the history can take up to its timeout of one minute. The replies come long before.
	DescribeTable("replies at once and writes the Incident when the library cannot take the reports",
		func(ctx SpecContext, config func(context.Context) *rest.Config) {
			name := uniqueName("no-library")
			createNode(ctx, name)
			cleanupIncident(name)

			opts := historyOptions
			opts.Timeout = time.Minute
			s := NewIncidentService(env.Client, runHistory(config(ctx), opts))

			// The second report comes while the history waits for the reply to the first.
			start := time.Now()

			Expect(report(ctx, s, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, s, failure(name, "GpuXidError"))).To(Succeed())
			Expect(time.Since(start)).To(BeNumerically("<", 5*time.Second))

			Expect(getIncident(ctx, name).Spec.Incidents[0].Impact[0].Reasons).To(ConsistOf("DeviceFellOffBus",
				"GpuXidError"))
		},
		Entry("a library that is down", func(ctx context.Context) *rest.Config {
			return unreachable(ctx, false)
		}),
		Entry("a library that does not answer", func(ctx context.Context) *rest.Config {
			return unreachable(ctx, true)
		}),
		// The API server of envtest has no APIService of the library, so it replies NotFound.
		Entry("an API server with no APIService of the library", func(context.Context) *rest.Config {
			return rest.CopyConfig(env.Config)
		}),
	)
})
