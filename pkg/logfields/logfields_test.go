package logfields

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/component-base/featuregate"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/klog/v2"
)

// applyFormat applies the logging configuration with the format, as the commands do, and writes the logs into out.
// The configuration goes back to the default after the spec.
func applyFormat(format string, out *bytes.Buffer) {
	GinkgoHelper()

	gate := featuregate.NewFeatureGate()
	Expect(logsapi.AddFeatureGates(gate)).To(Succeed())

	config := logsapi.NewLoggingConfiguration()
	config.Format = format

	Expect(logsapi.ValidateAndApplyWithOptions(config, &logsapi.LoggingOptions{ErrorStream: out, InfoStream: out},
		gate)).To(Succeed())
	DeferCleanup(func() {
		Expect(logsapi.ResetForTest(gate)).To(Succeed())
		inLogger.Store(false)
	})
}

// jsonLines parses each line of out as a JSON object.
func jsonLines(out *bytes.Buffer) []map[string]any {
	GinkgoHelper()

	var lines []map[string]any

	scanner := bufio.NewScanner(out)
	for scanner.Scan() {
		line := map[string]any{}
		Expect(json.Unmarshal(scanner.Bytes(), &line)).To(Succeed(), "the line %q", scanner.Text())

		lines = append(lines, line)
	}

	return lines
}

var _ = Describe("The JSON log format", func() {
	BeforeEach(func() {
		Set("module", "quarantine", "version", "v0.0.1-test")
		DeferCleanup(func() { Set() })
	})

	It("adds the module and the version to each line: of klog, and of the logger of a context", func() {
		var out bytes.Buffer
		applyFormat(logsapi.JSONLogFormat, &out)

		klog.InfoS("A line of klog", "key", "value")

		ctx := klog.NewContext(context.Background(), klog.Background().WithValues("name", "worker-1"))
		klog.FromContext(ctx).Error(nil, "A line of the logger of a context")
		klog.Flush()

		lines := jsonLines(&out)
		Expect(lines).To(HaveLen(2))
		Expect(lines).To(HaveEach(And(HaveKeyWithValue("module", "quarantine"),
			HaveKeyWithValue("version", "v0.0.1-test"))))
		Expect(lines[0]).To(HaveKeyWithValue("msg", "A line of klog"))
		Expect(lines[1]).To(HaveKeyWithValue("name", "worker-1"))

		// The JSON logger adds the values, so the start line does not add them again.
		Expect(Unlogged()).To(BeEmpty())
	})

	It("gives the values to the start line with the text format, whose lines do not have them", func() {
		var out bytes.Buffer
		applyFormat(logsapi.DefaultLogFormat, &out)

		Expect(Unlogged()).To(Equal([]any{"module", "quarantine", "version", "v0.0.1-test"}))
	})
})
