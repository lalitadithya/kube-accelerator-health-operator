package v1alpha1

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NameLength is the length of the name of an IncidentReport. The name is the
// first hexadecimal characters of the hash of its spec, as the short hash of a
// commit in git. Unlike git, a name never gets longer, because then a name
// depends on the reports before it.
//
// Nothing deletes a report. The first collision of two names is expected near
// 20 million reports. A report with the name of a stored report then fails:
// the apiserver refuses it with Conflict when it serves the reports, and the
// API server of a custom resource returns AlreadyExists.
const NameLength = 12

// HashAnnotation is the annotation that holds the full hash of the spec of an
// IncidentReport. A new report can have the name of a stored report, but
// another full hash. Then the two names collide.
const HashAnnotation = APIGroupName + "/hash"

// SetHashName sets the annotation HashAnnotation of the report to the hash of its
// spec. When the report has no name, it also sets the name: the first
// NameLength characters of the hash. The incident service names its reports
// with it. The apiserver does too when it serves the reports, and its
// validation compares a name of the request with the hash.
func (r *IncidentReport) SetHashName() error {
	hash, err := Hash(&r.Spec)
	if err != nil {
		return err
	}

	metav1.SetMetaDataAnnotation(&r.ObjectMeta, HashAnnotation, hash)

	if r.Name == "" {
		r.Name = hash[:NameLength]
	}

	return nil
}

// Hash returns the SHA-256 of the canonical form of spec, as 64 hexadecimal
// characters. The name of a report is the first NameLength characters of its
// hash. The hash is a function of the spec only. Thus each replica of the
// apiserver gives the same name to a report, also after a restart.
func Hash(spec *IncidentReportSpec) (string, error) {
	body, err := canonical(spec)
	if err != nil {
		return "", err
	}

	sum := sha256.Sum256(body)

	return hex.EncodeToString(sum[:]), nil
}

// canonical returns the canonical form of spec: the body of the report. It is
// the JSON of spec, decoded and encoded again. Thus the JSON has no
// whitespace, and the keys of each object are in order, also in the values of
// the measurements. The lists keep their order, because the order of the steps
// of a recovery ladder is important. A number keeps its text: 79 and 79.0 are
// different bodies. The start time has a precision of one second, as in the
// JSON of a metav1.Time.
//
// Each field of the spec is omitempty. Thus a field that is not set and an
// empty field give the same JSON: an empty string, list or map is not in the
// JSON. An impact with no field is {}, as an impact that is not set.
func canonical(spec *IncidentReportSpec) ([]byte, error) {
	data, err := json.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the spec: %w", err)
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()

	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("failed to decode the spec: %w", err)
	}

	return json.Marshal(value)
}
