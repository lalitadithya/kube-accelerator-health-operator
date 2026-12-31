package postgresqltest

import (
	"fmt"
	"path/filepath"
	"runtime"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// StatementsFile returns the path of the statements file of the chart, so that the tests use the SQL of the chart.
func StatementsFile() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("failed to find the source file of package postgresqltest: %w", sharederrors.ErrNotFound)
	}

	root := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "..")

	return filepath.Join(root, "deploy", "kube-accelerator-health-operator", "files", "postgresql", "statements.yaml"), nil
}
