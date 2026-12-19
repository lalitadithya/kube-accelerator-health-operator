package app_test

import (
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/metadata"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing/tracingtest"
)

// reportSpanName is the name of the span of a Report call.
const reportSpanName = "incident.IncidentServiceV1/Report"

// The trace context that a caller sends in the metadata of its call.
const (
	callerTraceID = "11111111111111111111111111111111"
	callerSpanID  = "2222222222222222"
)

// spanWithID returns the span of spans with the ID.
func spanWithID(g Gomega, spans []tracingtest.Span, id string) tracingtest.Span {
	for _, span := range spans {
		if span.SpanID == id {
			return span
		}
	}

	g.Expect(id).To(BeEmpty(), "no span with the ID")

	return tracingtest.Span{}
}

// descends reports whether the span with the ID id has an ancestor with the ID ancestor in spans.
func descends(spans []tracingtest.Span, id, ancestor string) bool {
	byID := map[string]tracingtest.Span{}
	for _, span := range spans {
		byID[span.SpanID] = span
	}

	for span, found := byID[id]; found && span.ParentSpanID != ""; span, found = byID[span.ParentSpanID] {
		if span.ParentSpanID == ancestor {
			return true
		}
	}

	return false
}

// matching returns the spans with the name, and with each attribute of attributes, as key and value pairs.
func matching(spans []tracingtest.Span, name string, attributes ...string) []tracingtest.Span {
	var found []tracingtest.Span

	for _, span := range spans {
		matches := span.Name == name
		for i := 0; i+1 < len(attributes); i += 2 {
			matches = matches && span.Attributes[attributes[i]] == attributes[i+1]
		}

		if matches {
			found = append(found, span)
		}
	}

	return found
}

// The apiservers send their spans to a collector in the process of the specs, through --tracing-config-file. A write
// of an Incident starts its trace, and puts its context into the annotation of the Incident.
var _ = Describe("The traces of the incident service", Ordered, func() {
	var (
		collector *tracingtest.Collector
		// sampled and unsampled are the tracing configurations with each Report sampled, and with none.
		sampled, unsampled string
	)

	BeforeAll(func(ctx SpecContext) {
		GinkgoT().Setenv("OTEL_BSP_SCHEDULE_DELAY", tracingtest.ScheduleDelay)

		var err error

		collector, err = tracingtest.Start(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(collector.Stop)

		for path, rate := range map[*string]int32{&sampled: 1000000, &unsampled: 0} {
			dir := filepath.Join(GinkgoT().TempDir(), "tracing")
			Expect(os.Mkdir(dir, 0o700)).To(Succeed())

			*path, err = collector.WriteConfig(dir, rate)
			Expect(err).NotTo(HaveOccurred())
		}
	})

	// writeOf waits for the write span of the context of the annotation of the Incident, and returns the spans of its
	// trace with it.
	writeOf := func(incident *v1alpha1.Incident) (tracingtest.Span, []tracingtest.Span) {
		GinkgoHelper()

		written := tracing.SpanContextOf(incident)
		Expect(written.IsSampled()).To(BeTrue(), "the annotation %q", incident.Annotations[tracing.Annotation])

		var (
			write tracingtest.Span
			spans []tracingtest.Span
		)

		Eventually(func(g Gomega) {
			spans = collector.Trace(written.TraceID().String())
			write = spanWithID(g, spans, written.SpanID().String())
		}).Should(Succeed())

		Expect(write.Name).To(Equal(incidentservice.WriteSpanName))
		Expect(write.Service).To(Equal("accelerator-health-apiserver"))
		Expect(write.Attributes).To(HaveKeyWithValue("k8s.node.name", incident.Name))

		return write, spans
	}

	It("put the context of the write span into the Incident, under the Report span, which only links to the "+
		"context of the caller; an identical resend and a refused call write nothing", func(ctx SpecContext) {
		full := startFullServer(ctx, apiservertesting.Options{}, "--tracing-config-file="+sampled)
		node := newNode(ctx)

		callerCtx := metadata.AppendToOutgoingContext(ctx, "traceparent",
			"00-"+callerTraceID+"-"+callerSpanID+"-01")
		Expect(full.report(callerCtx, nodeFailure(node.Name))).To(Succeed())

		incident := &v1alpha1.Incident{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, incident)).To(Succeed())

		write, spans := writeOf(incident)
		Expect(write.Attributes).To(HaveKeyWithValue("incident.created", "true"))

		var report tracingtest.Span

		Eventually(func(g Gomega) {
			spans = collector.Trace(write.TraceID)
			report = spanWithID(g, spans, write.ParentSpanID)
			// The create of the Incident on the kube-apiserver is a client span of the write.
			g.Expect(matching(spans, "HTTP POST")).To(ContainElement(HaveField("ParentSpanID", write.SpanID)))
		}).Should(Succeed())

		Expect(report.Name).To(Equal(reportSpanName))
		Expect(report.ParentSpanID).To(BeEmpty())
		Expect(report.Links).To(ConsistOf(callerTraceID + "/" + callerSpanID))
		Expect(report.Attributes).To(HaveKeyWithValue("rpc.response.status_code", "OK"))

		reports := len(matching(collector.Spans(), reportSpanName))
		Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())
		Expect(full.reportAs(ctx, "", nodeFailure(node.Name))).NotTo(Succeed())

		Eventually(func() []tracingtest.Span { return matching(collector.Spans(), reportSpanName) }).
			Should(HaveLen(reports + 2))
		Expect(matching(collector.Spans(), reportSpanName, "rpc.response.status_code", "UNAUTHENTICATED")).
			NotTo(BeEmpty())
		Expect(matching(collector.Spans(), incidentservice.WriteSpanName, "k8s.node.name", node.Name)).To(HaveLen(1))

		resent := &v1alpha1.Incident{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, resent)).To(Succeed())
		Expect(resent.Annotations).To(HaveKeyWithValue(tracing.Annotation, incident.Annotations[tracing.Annotation]))
	})

	It("start a trace for each write when no Report is sampled, and link each write to the change before",
		func(ctx SpecContext) {
			full := startFullServer(ctx, apiservertesting.Options{}, "--tracing-config-file="+unsampled)
			node := newNode(ctx)

			Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())

			opened := &v1alpha1.Incident{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, opened)).To(Succeed())

			first, _ := writeOf(opened)
			Expect(first.ParentSpanID).To(BeEmpty())
			// The link is the Report span, which records nothing.
			Expect(first.Links).To(HaveLen(1))

			resolved := nodeFailure(node.Name)
			resolved.Status = incidentv1.IncidentStatus_RESOLVED
			Expect(full.report(ctx, resolved)).To(Succeed())

			closed := &v1alpha1.Incident{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, closed)).To(Succeed())

			second, _ := writeOf(closed)
			Expect(second.TraceID).NotTo(Equal(first.TraceID))
			Expect(second.Links).To(ContainElement(first.TraceID + "/" + first.SpanID))
			Expect(matching(collector.Trace(first.TraceID), reportSpanName)).To(BeEmpty())
		})

	It("record the request of the loopback client and the commands of MongoDB under the write span, in the "+
		"MongoDB mode", func(ctx SpecContext) {
		full := startFullServer(ctx, apiservertesting.Options{MongoDB: replicaSet}, "--tracing-config-file="+sampled)
		admin, err := full.server.AdminConfig(ctx, env, "apiserver-tracing-admin")
		Expect(err).NotTo(HaveOccurred())

		node := newNode(ctx)
		Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())

		incident := &v1alpha1.Incident{}
		Expect(incidentsClient(admin).Get(ctx, client.ObjectKey{Name: node.Name}, incident)).To(Succeed())

		write, _ := writeOf(incident)

		Eventually(func(g Gomega) {
			spans := collector.Trace(write.TraceID)

			var commands []tracingtest.Span

			for _, span := range spans {
				if span.Attributes["db.system.name"] == "mongodb" && descends(spans, span.SpanID, write.SpanID) {
					commands = append(commands, span)
				}
			}

			g.Expect(commands).NotTo(BeEmpty())
			g.Expect(matching(spans, "HTTP POST")).To(ContainElement(HaveField("ParentSpanID", write.SpanID)))
		}).Should(Succeed())
	})
})
