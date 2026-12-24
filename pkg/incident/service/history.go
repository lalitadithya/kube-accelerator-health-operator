package service

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// startHistory starts the history of a call before the write, and returns the channel that its end closes.
func (s *IncidentService) startHistory(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
	rules map[*incidentv1.Incident]string,
) <-chan struct{} {
	done := make(chan struct{})

	go func() {
		defer close(done)

		if s.history {
			s.createReports(ctx, nodeName, agent, incidents, rules)
		}
	}()

	return done
}

// createReports creates the IncidentReport of each incident in order, with its override rule, until the call ends.
func (s *IncidentService) createReports(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
	rules map[*incidentv1.Incident]string,
) {
	logger := klog.FromContext(ctx)
	left := len(incidents)

	for _, incident := range incidents {
		if ctx.Err() != nil {
			break
		}

		report, err := convert.IncidentReport(nodeName, agent, incident)
		if err != nil {
			left--

			logger.V(2).Info("Failed to convert an incident to an IncidentReport",
				"incident", incident.GetReason(),
				"err", err)

			continue
		}

		if rule, ok := rules[incident]; ok {
			metav1.SetMetaDataAnnotation(&report.ObjectMeta, incidentv1alpha1.OverrideRuleAnnotation, rule)
		}

		err = s.client.Create(ctx, report)

		switch {
		case err == nil:
			logger.V(4).Info("Created IncidentReport", "incidentReport", report.Name)
		case apierrors.IsAlreadyExists(err):
			logger.V(4).Info("The IncidentReport exists", "incidentReport", report.Name)
		case ctx.Err() != nil:
			continue
		default:
			lostReports.WithLabelValues(lostFailed).Inc()
			logger.V(2).Info("Failed to create an IncidentReport", "incidentReport", report.Name, "err", err)
		}

		left--
	}

	if left > 0 {
		lostReports.WithLabelValues(lostCancelled).Add(float64(left))
		logger.V(2).Info("The end of the call stopped the IncidentReports that were not created", "count", left)
	}
}
