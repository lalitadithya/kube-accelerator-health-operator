package postgresqltest

import (
	"errors"
	"path/filepath"
	"runtime"
)

// StatementsFile returns the path of the statements file of the chart, so that the tests use the SQL of the chart.
func StatementsFile() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("failed to find the source file of package postgresqltest")
	}

	root := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "..")

	return filepath.Join(root, "deploy", "kube-accelerator-health-operator", "files", "postgresql", "statements.yaml"), nil
}
