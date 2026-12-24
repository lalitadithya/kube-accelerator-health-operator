package controller

import (
	"fmt"
	"os"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
)

// codecs decode the pod file, and refuse a field that a v1 Pod does not have.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(scheme))

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// LoadPod reads the v1 Pod in the YAML file at path: the pod of each log collection.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.launchLogCollectorJob
func LoadPod(path string) (*corev1.Pod, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the pod file: %w", err)
	}

	decoded, _, err := codecs.UniversalDeserializer().Decode(content, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the pod file %s: %w", path, err)
	}

	pod, ok := decoded.(*corev1.Pod)
	if !ok {
		return nil, fmt.Errorf("the pod file %s has a %T, not a Pod", path, decoded)
	}

	return pod, nil
}
