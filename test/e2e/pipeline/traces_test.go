//go:build e2e

package pipeline

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The names of the spans of the trace of a report.
const (
	reportSpan      = "incident.IncidentServiceV1/Report"
	writeSpan       = "incidentservice.write"
	quarantinePass  = "quarantine.reconcile"
	drainerPass     = "drainer.reconcile"
	remediationPass = "remediation.reconcile"
)

// spanWithID returns the span of spans with the ID, or a span with no name.
func spanWithID(spans []framework.Span, id string) framework.Span {
	for _, span := range spans {
		if span.SpanID == id {
			return span
		}
	}

	return framework.Span{}
}

// childrenOf returns the spans of spans with the name whose parent is the span with the ID parent.
func childrenOf(spans []framework.Span, parent, name string) []framework.Span {
	var children []framework.Span

	for _, span := range spans {
		if span.ParentSpanID == parent && span.Name == name {
			children = append(children, span)
		}
	}

	return children
}

// descends reports whether the span with the ID id has an ancestor with the ID ancestor in spans.
func descends(spans []framework.Span, id, ancestor string) bool {
	for span := spanWithID(spans, id); span.ParentSpanID != ""; span = spanWithID(spans, span.ParentSpanID) {
		if span.ParentSpanID == ancestor {
			return true
		}
	}

	return false
}

// The E2E mode of the Tiltfile deploys Jaeger, and the chart sends each trace to it. A report of a failure starts a
// trace, which the Incident keeps in its annotation. The passes of the stages continue it, and the RemediationRequest
// carries it to a remediation plugin.
var _ = Describe("The trace of a failure of a node", Ordered, func() {
	var (
		node, namespace string
		request         string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, framework.Controllers, defaultPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, 1)
		namespace = f.CreateNamespace(ctx, immediatePrefix, nil)
	})

	It("runs from the Report through the passes of the quarantine, the drain and the remediation, with their API "+
		"calls", func(ctx SpecContext) {
		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		f.Report(ctx, gpuFailure(node, gpu0, reboot))
		waitForCordon(ctx, node, true)
		f.WaitForPodsDeleted(ctx, namespace, pods)
		remediation := f.WaitForRemediationRequest(ctx, request)

		incident := getIncident(ctx, node)
		traceID, write := framework.TraceIDOf(incident), framework.SpanIDOf(incident)
		Expect(traceID).NotTo(BeEmpty(), "the Incident %s has no trace context", node)
		Expect(framework.TraceIDOf(remediation)).To(Equal(traceID))

		Eventually(ctx, func(g Gomega) {
			spans, err := f.Trace(ctx, traceID)
			g.Expect(err).NotTo(HaveOccurred())

			g.Expect(spanWithID(spans, write)).To(And(HaveField("Name", writeSpan),
				HaveField("Service", "accelerator-health-apiserver")))
			g.Expect(spanWithID(spans, spanWithID(spans, write).ParentSpanID).Name).To(Equal(reportSpan))

			quarantines := childrenOf(spans, write, quarantinePass)
			g.Expect(quarantines).NotTo(BeEmpty(), "no pass of the quarantine")
			g.Expect(quarantines[0].Service).To(Equal("accelerator-health-quarantine"))

			var patches, evictions []framework.Span

			for _, pass := range quarantines {
				patches = append(patches, childrenOf(spans, pass.SpanID, "HTTP PATCH")...)
			}

			for _, pass := range childrenOf(spans, write, drainerPass) {
				for _, post := range childrenOf(spans, pass.SpanID, "HTTP POST") {
					if strings.Contains(post.Tags["url.full"], "/eviction") {
						evictions = append(evictions, post)
					}
				}
			}

			g.Expect(patches).NotTo(BeEmpty(), "no cordon of the node in the trace")
			g.Expect(evictions).NotTo(BeEmpty(), "no eviction in the trace")
			g.Expect(childrenOf(spans, write, remediationPass)).To(ContainElement(HaveField("Events",
				ContainElement("object.created"))), "no pass that created the RemediationRequest")

			if !f.IncidentsFromAPIServer {
				return
			}

			// In the MongoDB mode, the apiserver writes the Incident with its loopback client, and the commands of
			// MongoDB are in the trace.
			var commands []framework.Span

			for _, span := range spans {
				if span.Tags["db.system.name"] == "mongodb" && descends(spans, span.SpanID, write) {
					commands = append(commands, span)
				}
			}

			g.Expect(commands).NotTo(BeEmpty(), "no command of MongoDB under the write")
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})
})
