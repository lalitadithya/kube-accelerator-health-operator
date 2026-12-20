package incidentservice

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
	// node is the node of the incident.
	node string
	// report is the IncidentReport of the incident.
	report *v1alpha1.IncidentReport
}

// reportsOf returns the IncidentReport of each incident of the batch in order, or none with the history off.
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

// createReports is the report path: it creates the IncidentReports in order, and counts and logs the lost reports.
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
