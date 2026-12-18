package incidentservice

// This file is the history of the incidents: the IncidentReports that the service creates at the end of Report.

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// createReports creates an IncidentReport for each incident of each node of changed, in order. With the history off,
// it creates no report. A report that the API server has is AlreadyExists: the same name is the same hash. A report
// that fails does not stop the other reports, and it does not change the reply of Report. Only a change of the
// Incident creates reports, so a resend of the batch would create no report: the log tells of each failed report. The
// context of the request bounds the creates.
func (s *IncidentService) createReports(ctx context.Context, changed []string,
	nodes map[string][]*incidentv1.Incident) {
	if !s.history {
		return
	}

	logger := klog.FromContext(ctx)

	for _, node := range changed {
		for _, incident := range nodes[node] {
			report, err := convert.IncidentReport(incident)
			if err != nil {
				logger.Error(err, "Failed to convert an incident to an IncidentReport", "node", node)
				continue
			}

			err = s.client.Create(ctx, report)

			switch {
			case err == nil:
				logger.V(4).Info("Created IncidentReport", "node", node, "incidentReport", report.Name)
			case apierrors.IsAlreadyExists(err):
				logger.V(4).Info("The IncidentReport exists", "node", node, "incidentReport", report.Name)
			default:
				logger.Error(err, "Failed to create an IncidentReport", "node", node, "incidentReport", report.Name)
			}
		}
	}
}
