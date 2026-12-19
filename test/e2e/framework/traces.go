package framework

// This file reads the traces of the pipeline from Jaeger, which the Tiltfile deploys with E2E=1. The apiserver and
// the controllers send their spans to it.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

const (
	// jaegerSelector selects the pod of Jaeger in Namespace.
	jaegerSelector = "app.kubernetes.io/name=jaeger"

	// jaegerQueryPort is the port of the query API of Jaeger.
	jaegerQueryPort = 16686
)

// Span is a span of a trace in Jaeger.
type Span struct {
	// Service is the service.name of the process of the span.
	Service string
	Name    string
	SpanID  string
	// ParentSpanID is the ID of the parent span, or empty for a root span.
	ParentSpanID string
	// Tags holds the attributes of the span, as strings.
	Tags map[string]string
	// Events holds the names of the events of the span.
	Events []string
}

// jaegerTraces is the reply of the query API of Jaeger for a trace.
type jaegerTraces struct {
	Data []struct {
		Spans []struct {
			SpanID        string `json:"spanID"`
			OperationName string `json:"operationName"`
			References    []struct {
				RefType string `json:"refType"`
				SpanID  string `json:"spanID"`
			} `json:"references"`
			Tags []jaegerField `json:"tags"`
			Logs []struct {
				Fields []jaegerField `json:"fields"`
			} `json:"logs"`
			ProcessID string `json:"processID"`
		} `json:"spans"`
		Processes map[string]struct {
			ServiceName string `json:"serviceName"`
		} `json:"processes"`
	} `json:"data"`
}

// jaegerField is a tag of a span, or a field of an event, in the query API of Jaeger.
type jaegerField struct {
	Key   string `json:"key"`
	Value any    `json:"value"`
}

// TraceIDOf returns the trace ID of the annotation of the trace context of obj, or "" when obj has none.
func TraceIDOf(obj metav1.Object) string {
	spanContext := tracing.SpanContextOf(obj)
	if !spanContext.IsValid() {
		return ""
	}

	return spanContext.TraceID().String()
}

// SpanIDOf returns the span ID of the annotation of the trace context of obj, or "" when obj has none.
func SpanIDOf(obj metav1.Object) string {
	spanContext := tracing.SpanContextOf(obj)
	if !spanContext.IsValid() {
		return ""
	}

	return spanContext.SpanID().String()
}

// Trace returns the spans of the trace with the ID traceID from Jaeger, through a port forward to its pod. It returns
// no span while Jaeger does not have the trace: the processes send their spans in batches.
func (f *Framework) Trace(ctx context.Context, traceID string) ([]Span, error) {
	pod, err := f.jaegerPod(ctx)
	if err != nil {
		return nil, err
	}

	stop := make(chan struct{})
	defer close(stop)

	local, err := forward(f.Config, f.Clientset, pod, jaegerQueryPort, stop)
	if err != nil {
		return nil, err
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/api/traces/%s", local, traceID), nil)
	if err != nil {
		return nil, err
	}

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("read the trace %s from Jaeger: %w", traceID, err)
	}
	defer response.Body.Close()

	if response.StatusCode == http.StatusNotFound {
		return nil, nil
	}

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("read the trace %s from Jaeger: %s: %s", traceID, response.Status, body)
	}

	traces := &jaegerTraces{}
	if err := json.Unmarshal(body, traces); err != nil {
		return nil, fmt.Errorf("decode the trace %s of Jaeger: %w", traceID, err)
	}

	return spansOf(traces), nil
}

// jaegerPod returns a ready pod of Jaeger.
func (f *Framework) jaegerPod(ctx context.Context) (string, error) {
	pods, err := f.Clientset.CoreV1().Pods(Namespace).List(ctx, metav1.ListOptions{LabelSelector: jaegerSelector})
	if err != nil {
		return "", fmt.Errorf("list the pods of Jaeger: %w", err)
	}

	for i := range pods.Items {
		if pod := &pods.Items[i]; pod.DeletionTimestamp == nil && podReady(pod) {
			return pod.Name, nil
		}
	}

	return "", errors.New("no pod of Jaeger is ready: start the environment with E2E=1, which deploys it")
}

// spansOf returns the spans of the reply of Jaeger.
func spansOf(traces *jaegerTraces) []Span {
	var spans []Span

	for _, trace := range traces.Data {
		for _, s := range trace.Spans {
			span := Span{Service: trace.Processes[s.ProcessID].ServiceName, Name: s.OperationName, SpanID: s.SpanID,
				Tags: map[string]string{}}

			for _, reference := range s.References {
				if reference.RefType == "CHILD_OF" {
					span.ParentSpanID = reference.SpanID
				}
			}

			for _, tag := range s.Tags {
				span.Tags[tag.Key] = fmt.Sprint(tag.Value)
			}

			for _, log := range s.Logs {
				for _, field := range log.Fields {
					if field.Key == "event" {
						span.Events = append(span.Events, fmt.Sprint(field.Value))
					}
				}
			}

			spans = append(spans, span)
		}
	}

	return spans
}
