package incidentservice

// This file is the report path of Report: the history of the incidents, as IncidentReports. It runs next to the
// incident path, and its result never changes the reply.

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// pendingReport is the IncidentReport of an incident, with the node of the incident for the logs.
type pendingReport struct {
	node   string
	report *v1alpha1.IncidentReport
}

// reportsOf returns the IncidentReport of each incident of the batch, in the order of the batch. The batch has a valid
// node for each incident (see byNode). With the history off, it returns none. An incident that does not convert gets
// no report: the log and the metric of the lost reports tell of it.
func (s *IncidentService) reportsOf(ctx context.Context, incidents []*incidentv1.Incident) []pendingReport {
	if !s.history {
		return nil
	}

	reports := make([]pendingReport, 0, len(incidents))

	for _, incident := range incidents {
		node, _ := nodeOf(incident.GetImpact())

		report, err := convert.IncidentReport(incident)
		if err != nil {
			lostReports.WithLabelValues(lostFailed).Inc()
			klog.FromContext(ctx).V(2).Info("Failed to convert an incident to an IncidentReport", "node", node,
				"err", err)

			continue
		}

		reports = append(reports, pendingReport{node: node, report: report})
	}

	return reports
}

// createReports is the report path: it creates the IncidentReports, in order. A report that exists is AlreadyExists:
// the same name is the same hash, so an identical resend adds no report. A report that fails does not stop the other
// reports. When ctx ends, the reports that are not created yet are lost: the reply after the write of an Incident
// ends ctx. The metric of the lost reports counts each failed and each stopped report, and the log tells of them.
func (s *IncidentService) createReports(ctx context.Context, reports []pendingReport) {
	logger := klog.FromContext(ctx)

	for i, pending := range reports {
		if ctx.Err() != nil {
			stopReports(ctx, reports[i:])

			return
		}

		err := s.client.Create(ctx, pending.report)

		switch {
		case err == nil:
			logger.V(4).Info("Created IncidentReport", "node", pending.node, "incidentReport", pending.report.Name)
		case apierrors.IsAlreadyExists(err):
			logger.V(4).Info("The IncidentReport exists", "node", pending.node, "incidentReport", pending.report.Name)
		case ctx.Err() != nil:
			stopReports(ctx, reports[i:])

			return
		default:
			lostReports.WithLabelValues(lostFailed).Inc()
			logger.V(2).Info("Failed to create an IncidentReport", "node", pending.node,
				"incidentReport", pending.report.Name, "err", err)
		}
	}
}

// stopReports counts and logs the reports that the end of ctx stopped.
func stopReports(ctx context.Context, reports []pendingReport) {
	lostReports.WithLabelValues(lostCancelled).Add(float64(len(reports)))

	names := make([]string, 0, len(reports))
	for _, pending := range reports {
		names = append(names, pending.report.Name)
	}

	klog.FromContext(ctx).V(2).Info("The reply stopped the IncidentReports that were not created", "incidentReports",
		names)
}
