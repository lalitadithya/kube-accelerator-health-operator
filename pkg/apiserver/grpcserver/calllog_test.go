package grpcserver

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

// reportMethod is the method of the calls of the specs.
const reportMethod = "/incident.IncidentServiceV1/Report"

// logContext returns a context whose logger writes JSON lines at the verbosity into lines.
func logContext(verbosity int, lines *[]map[string]any) context.Context {
	logger := funcr.NewJSON(func(obj string) {
		line := map[string]any{}
		Expect(json.Unmarshal([]byte(obj), &line)).To(Succeed())

		*lines = append(*lines, line)
	}, funcr.Options{Verbosity: verbosity})

	return klog.NewContext(context.Background(), logger)
}

var _ = Describe("The log of the gRPC calls", func() {
	It("writes one line for each call at the verbosity 2, with the caller that the authentication sets", func() {
		var lines []map[string]any

		reply, err := logCalls(logContext(2, &lines), "request", &grpc.UnaryServerInfo{FullMethod: reportMethod},
			func(ctx context.Context, _ any) (any, error) {
				CallRecordFromContext(ctx).Caller = "system:serviceaccount:health:check"

				return "handled", nil
			})
		Expect(err).NotTo(HaveOccurred())
		Expect(reply).To(Equal("handled"))

		Expect(lines).To(ConsistOf(And(HaveKeyWithValue("msg", "gRPC call"), HaveKeyWithValue("method", reportMethod),
			HaveKeyWithValue("caller", "system:serviceaccount:health:check"), HaveKeyWithValue("code", "OK"),
			HaveKey("duration"), Not(HaveKey("message")))))
	})

	It("also logs a call that an interceptor refuses, with its code and message", func() {
		var lines []map[string]any

		_, err := logCalls(logContext(2, &lines), "request", &grpc.UnaryServerInfo{FullMethod: reportMethod},
			func(context.Context, any) (any, error) {
				return nil, status.Error(codes.Unauthenticated, "the request has no token")
			})
		Expect(status.Code(err)).To(Equal(codes.Unauthenticated))

		Expect(lines).To(ConsistOf(And(HaveKeyWithValue("caller", ""), HaveKeyWithValue("code", "Unauthenticated"),
			HaveKeyWithValue("message", "the request has no token"))))

		_, err = logCalls(logContext(2, &lines), "request", &grpc.UnaryServerInfo{FullMethod: reportMethod},
			func(context.Context, any) (any, error) { return nil, errors.New("not a status") })
		Expect(err).To(MatchError("not a status"))
		Expect(lines[1]).To(HaveKeyWithValue("code", "Unknown"))
	})

	It("writes no line below the verbosity 2", func() {
		var lines []map[string]any

		_, err := logCalls(logContext(1, &lines), "request", &grpc.UnaryServerInfo{FullMethod: reportMethod},
			func(context.Context, any) (any, error) { return nil, nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(lines).To(BeEmpty())
	})
})
