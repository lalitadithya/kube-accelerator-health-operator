package v1alpha1

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// NameLength is the length of the name of an IncidentReport: the first
// hexadecimal characters of the hash of its spec, as the short hash of a
// commit in git. The apiserver deletes old reports, so it keeps few of them, and
// 7 characters are sufficient. Unlike git, the apiserver never makes a name
// longer to make it unique: then the name of a report would depend on the
// reports before it.
const NameLength = 7

// HashAnnotation is the annotation that holds the full hash of the spec of an
// IncidentReport. The apiserver sets it. A new report can have the name of a
// stored report, but another full hash. Then the two names collide, and the
// apiserver refuses the new report.
const HashAnnotation = GroupName + "/hash"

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
// the JSON of spec with no startTime, decoded and encoded again. Thus the JSON
// has no whitespace, and the keys of each object are in order, also in the
// values of the measurements. The lists keep their order, because the order of
// the steps of a recovery ladder is important. A number keeps its text: 79 and
// 79.0 are different bodies.
//
// Each field of the spec is omitempty. Thus a field that is not set and an
// empty field give the same JSON: an empty string, list or map is not in the
// JSON. An impact with no field is {}, as an impact that is not set.
func canonical(spec *IncidentReportSpec) ([]byte, error) {
	body := *spec
	body.StartTime = nil

	data, err := json.Marshal(&body)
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
