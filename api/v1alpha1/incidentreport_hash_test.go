package v1alpha1

import (
	"encoding/json"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// The measurements of the specs, in their JSON form. message has its keys in reverse order, and whitespace.
const (
	xid48   = `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"48"}`
	message = `{ "value": "DBE",  "@type": "type.googleapis.com/google.protobuf.StringValue" }`
)

// fullSpec returns a spec with each field set: a double bit ECC error of a GPU.
func fullSpec() *IncidentReportSpec {
	return &IncidentReportSpec{
		Impact: ReportImpact{Scope: ReportScopeDevice, ComponentKind: "GPU", ID: "gpu-1a2b", Node: "node-1"},
		Agent:  "gpu-health-monitor",
		Reason: "GpuDoubleBitEccError",
		Status: ReportStatusCritical,
		RecoveryLadder: []ReportRecoveryStep{{Scope: ReportScopeDevice, SuggestedAction: "COMPONENT_RESET"},
			{Scope: ReportScopeNode, SuggestedAction: "REBOOT"}},
		Measurements: map[string]runtime.RawExtension{
			"xid":     {Raw: []byte(xid48)},
			"message": {Raw: []byte(message)},
		},
		StartTime:       &metav1.Time{Time: time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)},
		ValidationTests: []string{"dcgm-diag"},
	}
}

// hashOf returns the hash of spec, and fails the spec on an error.
func hashOf(spec *IncidentReportSpec) string {
	GinkgoHelper()

	hash, err := Hash(spec)
	Expect(err).NotTo(HaveOccurred())

	return hash
}

// decodedSpec decodes the JSON of a spec, as the server decodes the body of a request.
func decodedSpec(body string) *IncidentReportSpec {
	GinkgoHelper()

	spec := &IncidentReportSpec{}
	Expect(json.Unmarshal([]byte(body), spec)).To(Succeed())

	return spec
}

var _ = Describe("The hash that names an IncidentReport", func() {
	It("reads the canonical form: the JSON of the spec with no startTime, no whitespace, and each key in order", func() {
		body, err := canonical(fullSpec())
		Expect(err).NotTo(HaveOccurred())
		Expect(string(body)).To(Equal(`{"agent":"gpu-health-monitor",` +
			`"impact":{"componentKind":"GPU","id":"gpu-1a2b","node":"node-1","scope":"DEVICE"},` +
			`"measurements":{` +
			`"message":{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"DBE"},` +
			`"xid":{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"48"}},` +
			`"reason":"GpuDoubleBitEccError",` +
			`"recoveryLadder":[{"scope":"DEVICE","suggestedAction":"COMPONENT_RESET"},` +
			`{"scope":"NODE","suggestedAction":"REBOOT"}],` +
			`"status":"CRITICAL","validationTests":["dcgm-diag"]}`))
	})

	// The value pins the canonical form: each replica, each restart and each version of the apiserver must give it. A
	// change of the value renames every report.
	It("is the SHA-256 of the canonical form in 64 hexadecimal characters, and a name is its first 7", func() {
		hash := hashOf(fullSpec())
		Expect(hash).To(Equal("cd797b18038fbedd9f5127d811406b9adc9cfaf272cfb6991f80bc9e9798ebb5"))
		Expect(NameLength).To(Equal(7))
		Expect(hash[:NameLength]).To(Equal("cd797b1"))
	})

	It("does not change with the order of the keys or the whitespace in a measurement", func() {
		compact := fullSpec()
		compact.Measurements["message"] = runtime.RawExtension{
			Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"DBE"}`)}

		Expect(hashOf(compact)).To(Equal(hashOf(fullSpec())))
	})

	It("gives the same hash to a missing field and to an empty field", func() {
		missing := decodedSpec(`{"impact":{"scope":"NODE"},"agent":"health-check","status":"RESOLVED"}`)
		empty := decodedSpec(`{"impact":{"scope":"NODE","id":"","name":""},"agent":"health-check","reason":"",` +
			`"status":"RESOLVED","recoveryLadder":[],"measurements":{},"startTime":null,"validationTests":[]}`)

		Expect(empty.RecoveryLadder).NotTo(BeNil())
		Expect(hashOf(empty)).To(Equal(hashOf(missing)))
	})

	It("gives the same hash to a spec with no impact and to an empty impact", func() {
		Expect(hashOf(decodedSpec(`{"agent":"health-check","impact":{}}`))).To(
			Equal(hashOf(decodedSpec(`{"agent":"health-check"}`))))
	})

	It("ignores the startTime, so that a heartbeat gets the name of its report", func() {
		later := fullSpec()
		later.StartTime = &metav1.Time{Time: later.StartTime.Add(time.Hour)}

		none := fullSpec()
		none.StartTime = nil

		Expect(hashOf(later)).To(Equal(hashOf(fullSpec())))
		Expect(hashOf(none)).To(Equal(hashOf(fullSpec())))
		Expect(later.StartTime).NotTo(BeNil(), "the hash changed the spec")
	})

	DescribeTable("changes with each field of the body, the measurements included",
		func(change func(*IncidentReportSpec)) {
			changed := fullSpec()
			change(changed)

			Expect(hashOf(changed)).NotTo(Equal(hashOf(fullSpec())))
		},
		Entry("another value of a measurement", func(s *IncidentReportSpec) {
			s.Measurements["xid"] = runtime.RawExtension{
				Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`)}
		}),
		Entry("another key of a measurement", func(s *IncidentReportSpec) {
			s.Measurements["code"] = s.Measurements["xid"]
			delete(s.Measurements, "xid")
		}),
		Entry("one more measurement", func(s *IncidentReportSpec) {
			s.Measurements["temperature"] = runtime.RawExtension{
				Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.DoubleValue","value":91.5}`)}
		}),
		Entry("no measurement", func(s *IncidentReportSpec) { s.Measurements = nil }),
		Entry("a number with another text, as 48 and 48.0", func(s *IncidentReportSpec) {
			s.Measurements["xid"] = runtime.RawExtension{
				Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":48.0}`)}
		}),
		Entry("another status", func(s *IncidentReportSpec) { s.Status = ReportStatusResolved }),
		Entry("another reason", func(s *IncidentReportSpec) { s.Reason = "GpuSingleBitEccError" }),
		Entry("another agent", func(s *IncidentReportSpec) { s.Agent = "syslog-health-monitor" }),
		Entry("another node of the impact", func(s *IncidentReportSpec) { s.Impact.Node = "node-2" }),
		Entry("the steps of the recovery ladder in another order", func(s *IncidentReportSpec) {
			s.RecoveryLadder[0], s.RecoveryLadder[1] = s.RecoveryLadder[1], s.RecoveryLadder[0]
		}),
		Entry("another validation test", func(s *IncidentReportSpec) { s.ValidationTests = []string{"nccl-test"} }),
	)

	It("fails for a measurement that is not JSON", func() {
		spec := fullSpec()
		spec.Measurements["xid"] = runtime.RawExtension{Raw: []byte(`{"value":`)}

		_, err := Hash(spec)
		Expect(err).To(MatchError(ContainSubstring("failed to encode the spec")))
	})
})
