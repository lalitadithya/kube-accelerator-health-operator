package incidentwebhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Path is the path of the webhook on the secure port of the apiserver.
const Path = "/incidents/validate"

// The kinds that the webhook checks.
const (
	// incidentKind is the kind of the Incidents.
	incidentKind = "Incident"
	// reportKind is the kind of the IncidentReports.
	reportKind = "IncidentReport"
)

// Webhook checks the Incidents and the IncidentReports of the CRD mode with the checks of a database mode.
type Webhook struct {
	// apiServer is the username of the writes of the incident service: the user of the client of the apiserver.
	apiServer string
	// incidentController is the agent of the incident controller as namespace/name, or empty with none.
	incidentController string
	// incidentControllerUser is the username of the service account of the incident controller, or empty with none.
	incidentControllerUser string
}

// New returns the webhook for the writes of the incident service as the user apiServer, and of the incident controller.
func New(apiServer, incidentController string) *Webhook {
	webhook := &Webhook{
		apiServer:          apiServer,
		incidentController: incidentController,
	}

	if namespace, name, found := strings.Cut(incidentController, "/"); found {
		webhook.incidentControllerUser = serviceaccount.MakeUsername(namespace, name)
	}

	return webhook
}

// Handler returns the HTTP handler, which denies a body that it cannot decode with status 200.
func (w *Webhook) Handler() http.Handler {
	return &admission.Webhook{Handler: w}
}

// Handle checks the object of req, and refuses it with the field errors of the check as Invalid.
func (w *Webhook) Handle(ctx context.Context, req admission.Request) admission.Response {
	logger := klog.FromContext(ctx).WithValues("kind", req.Kind.Kind, "name", req.Name, "operation", req.Operation)

	var (
		errs field.ErrorList
		err  error
	)

	switch req.Kind.Kind {
	case incidentKind:
		errs, err = w.checkIncident(req)
	case reportKind:
		errs, err = checkReport(req)
	default:
		err = fmt.Errorf("the webhook checks no %s", req.Kind.Kind)
	}

	if err != nil {
		logger.Error(err, "Failed to read the object of the request")

		return admission.Errored(http.StatusBadRequest, err)
	}

	if len(errs) > 0 {
		groupKind := schema.GroupKind{Group: req.Kind.Group, Kind: req.Kind.Kind}
		invalid := apierrors.NewInvalid(groupKind, req.Name, errs)

		logger.V(2).Info("Refused a write", "user", req.UserInfo.Username, "err", invalid)

		return admission.Response{AdmissionResponse: admissionv1.AdmissionResponse{
			Allowed: false,
			Result:  &invalid.ErrStatus,
		}}
	}

	return admission.Allowed("")
}

// checkIncident checks the spec of a create or of an update of an Incident for the writer of the request.
func (w *Webhook) checkIncident(req admission.Request) (field.ErrorList, error) {
	incident := &incidentv1alpha1.Incident{}
	if err := json.Unmarshal(req.Object.Raw, incident); err != nil {
		return nil, fmt.Errorf("failed to decode the Incident: %w", err)
	}

	var oldSpec *incidentv1alpha1.IncidentSpec

	if req.Operation == admissionv1.Update {
		old := &incidentv1alpha1.Incident{}
		if err := json.Unmarshal(req.OldObject.Raw, old); err != nil {
			return nil, fmt.Errorf("failed to decode the old Incident: %w", err)
		}

		oldSpec = &old.Spec
	}

	writer := w.writerOf(req.UserInfo.Username)

	return incidentvalidation.ValidateIncidentSpec(&incident.Spec, oldSpec, writer, w.incidentController), nil
}

// writerOf returns the writer of a user, as the strategy of the Incidents of the database modes decides it.
func (w *Webhook) writerOf(username string) incidentvalidation.Writer {
	switch {
	case username == w.apiServer:
		return incidentvalidation.APIServer
	case w.incidentControllerUser != "" && username == w.incidentControllerUser:
		return incidentvalidation.IncidentController
	default:
		return incidentvalidation.User
	}
}

// checkReport checks a new IncidentReport.
func checkReport(req admission.Request) (field.ErrorList, error) {
	report := &incidentv1alpha1.IncidentReport{}
	if err := json.Unmarshal(req.Object.Raw, report); err != nil {
		return nil, fmt.Errorf("failed to decode the IncidentReport: %w", err)
	}

	return incidentvalidation.ValidateIncidentReport(report), nil
}
