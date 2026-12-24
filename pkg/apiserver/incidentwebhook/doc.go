// Package incidentwebhook is the admission webhook that checks the Incidents and the IncidentReports in the CRD mode.
//
// In a database mode, the apiserver checks each write of the spec of an Incident with ValidateIncidentSpec, for the
// writer of the request. In the CRD mode, the kube-apiserver stores the custom resources, so this webhook runs the same
// checks. The writer comes from the user of the request. The user of the client of the apiserver is the incident
// service, and --incident-controller-service-account names the incident controller. Each other user changes only
// spec.responsePaused. The webhook also checks the create of an IncidentReport with ValidateIncidentReport.
//
// With --incident-webhook-enabled, the apiserver serves the webhook on its secure port, next to the preflight webhook,
// with the same certificate. The chart value apiserver.incidentWebhook.enabled sets the flag, and creates the
// ValidatingWebhookConfiguration with the failure policy Fail. Thus a spec write needs a ready apiserver. The
// configuration leaves out the status subresource, the deletes, and the updates that keep the spec.
package incidentwebhook
