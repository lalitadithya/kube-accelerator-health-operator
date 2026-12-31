package validationtests

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// codecs decode a ValidationTest and the Job or the Pod of its template, and refuse a field that a kind does not have.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	utilruntime.Must(incidentv1alpha1.AddConfigurationToScheme(scheme))
	utilruntime.Must(batchv1.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// Load reads the ValidationTests in the files of the folders dirs, one test in each file, and returns them by name.
// NVSentinel: lifecycle-manager/pkg/config/config.go: LoadConfig
func Load(ctx context.Context, dirs []string) (map[string]*incidentv1alpha1.ValidationTest, error) {
	tests := map[string]*incidentv1alpha1.ValidationTest{}
	files := map[string]string{}

	var errs []error

	for _, dir := range dirs {
		dirEntries, err := os.ReadDir(dir)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to read the folder of the ValidationTests: %w", err))

			continue
		}

		for _, dirEntry := range dirEntries {
			if strings.HasPrefix(dirEntry.Name(), "..") {
				continue
			}

			path := filepath.Join(dir, dirEntry.Name())

			test, err := loadFile(ctx, path)
			if err != nil {
				errs = append(errs, err)

				continue
			}

			if otherPath, ok := files[test.Name]; ok {
				errs = append(errs, fmt.Errorf("the files %s and %s both have the ValidationTest %s", otherPath, path, test.Name))

				continue
			}

			files[test.Name], tests[test.Name] = path, test
		}
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	klog.FromContext(ctx).Info("Read the ValidationTests", "tests", len(tests), "folders", dirs)

	return tests, nil
}

// loadFile decodes the ValidationTest of the file at path strictly, sets its defaults, and validates it.
// NVSentinel: lifecycle-manager/pkg/config/config.go: loadRaw
func loadFile(ctx context.Context, path string) (*incidentv1alpha1.ValidationTest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the ValidationTest file: %w", err)
	}

	document, err := singleDocument(data)
	if err != nil {
		return nil, fmt.Errorf("failed to read the ValidationTest file %s: %w", path, err)
	}

	obj, _, err := codecs.UniversalDeserializer().Decode(document, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the ValidationTest file %s: %w", path, err)
	}

	test, ok := obj.(*incidentv1alpha1.ValidationTest)
	if !ok {
		return nil, fmt.Errorf("the file %s has a %T, not a ValidationTest", path, obj)
	}

	applyDefaults(&test.Spec)

	if err := validate(ctx, test); err != nil {
		return nil, fmt.Errorf("failed to validate the ValidationTest %s of the file %s: %w", test.Name, path, err)
	}

	return test, nil
}

// singleDocument returns the YAML document of data, and fails when data has no document or more than one.
func singleDocument(data []byte) ([]byte, error) {
	reader := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))

	var documents [][]byte

	for {
		document, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}

			return nil, fmt.Errorf("failed to split the YAML documents: %w", err)
		}

		content, err := yaml.YAMLToJSON(document)
		if err != nil {
			return nil, fmt.Errorf("failed to parse a YAML document: %w", err)
		}

		if !bytes.Equal(content, []byte("null")) {
			documents = append(documents, document)
		}
	}

	if len(documents) != 1 {
		return nil, fmt.Errorf("the file has %d YAML documents, but it must have one ValidationTest", len(documents))
	}

	return documents[0], nil
}
