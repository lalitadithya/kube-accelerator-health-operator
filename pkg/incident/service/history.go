package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// errHistoryLate is the cause of the stop of a history that did not end in historyWait.
var errHistoryLate = fmt.Errorf("the history did not end in the wait of the call: %w", sharederrors.ErrTimeout)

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

// awaitHistory waits up to historyWait for the end of a history, else stops it with errHistoryLate and waits for it.
func (s *IncidentService) awaitHistory(history <-chan struct{}, stopHistory context.CancelCauseFunc) {
	timer := time.NewTimer(s.historyWait)
	defer timer.Stop()

	select {
	case <-history:
	case <-timer.C:
		stopHistory(errHistoryLate)
		<-history
	}
}

// createReports creates the IncidentReport of each incident at the same time, with its override rule, until ctx ends.
func (s *IncidentService) createReports(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
	rules map[*incidentv1.Incident]string,
) {
	logger := klog.FromContext(ctx)

	var creates sync.WaitGroup

	for _, incident := range incidents {
		report, err := convert.IncidentReport(nodeName, agent, incident)
		if err != nil {
			logger.V(2).Info("Failed to convert an incident to an IncidentReport",
				"incident", incident.GetReason(),
				"err", err)

			continue
		}

		if rule, ok := rules[incident]; ok {
			metav1.SetMetaDataAnnotation(&report.ObjectMeta, incidentv1alpha1.OverrideRuleAnnotation, rule)
		}

		creates.Go(func() {
			s.createReport(ctx, report)
		})
	}

	creates.Wait()
}

// createReport creates an IncidentReport, and counts it as lost when its create fails or the end of ctx stops it.
func (s *IncidentService) createReport(ctx context.Context, report *incidentv1alpha1.IncidentReport) {
	logger := klog.FromContext(ctx)

	err := s.reports.Create(ctx, report)
	if err != nil {
		switch {
		case apierrors.IsAlreadyExists(err):
			logger.V(4).Info("The IncidentReport exists", "incidentReport", report.Name)
		case errors.Is(context.Cause(ctx), sharederrors.ErrTimeout):
			lostReports.WithLabelValues(lostLate).Inc()
			logger.V(2).Info("The call stopped the IncidentReport: the history did not end in the wait of the call",
				"incidentReport", report.Name)
		case ctx.Err() != nil:
			lostReports.WithLabelValues(lostCancelled).Inc()
			logger.V(2).Info("The end of the call stopped the IncidentReport", "incidentReport", report.Name)
		default:
			lostReports.WithLabelValues(lostFailed).Inc()
			logger.V(2).Info("Failed to create an IncidentReport", "incidentReport", report.Name, "err", err)
		}

		return
	}

	logger.V(4).Info("Created IncidentReport", "incidentReport", report.Name)
}
