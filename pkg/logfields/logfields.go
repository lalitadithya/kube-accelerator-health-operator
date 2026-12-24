package logfields

// NVSentinel: commons/pkg/logger/logger.go

import (
	"sync/atomic"

	"github.com/go-logr/logr"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/logs/json"
)

// constantValues are the keys and the values of each line of the JSON format.
var constantValues []any

// inLogger is true after the JSON format created its logger, which adds constantValues to each line.
var inLogger atomic.Bool

// Set sets the keys and the values of each line of the JSON format, such as module and version.
// NVSentinel: commons/pkg/logger/logger.go: NewStructuredLogger
func Set(keysAndValues ...any) {
	constantValues = keysAndValues
}

// Unlogged returns the keys and the values of Set when the logger does not add them to each line, else none.
func Unlogged() []any {
	if inLogger.Load() {
		return nil
	}

	return constantValues
}

// jsonFactory is the JSON factory of component-base. Its logger has the values of Set.
type jsonFactory struct {
	json.Factory
}

// Create returns the logger of the JSON format, with the values of Set.
func (f jsonFactory) Create(
	config logsapi.LoggingConfiguration,
	options logsapi.LoggingOptions,
) (logr.Logger, logsapi.RuntimeControl) {
	logger, control := f.Factory.Create(config, options)

	inLogger.Store(true)

	return logger.WithValues(constantValues...), control
}

// init registers jsonFactory as the JSON log format.
func init() {
	utilruntime.Must(logsapi.RegisterLogFormat(logsapi.JSONLogFormat, jsonFactory{}, logsapi.LoggingBetaOptions))
}
