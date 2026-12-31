package grpcvalidation

import (
	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
)

// The limits of a call.
const (
	// MaxIncidents is the most incidents of a call.
	MaxIncidents = 10
	// MaxImpacts is the most impacts of an incident.
	MaxImpacts = 10
	// MaxEncodedMeasurementBytes is the most bytes of the type URL and the value of a measurement before its conversion.
	MaxEncodedMeasurementBytes = 4 * incidentvalidation.MaxMeasurementBytes
)
