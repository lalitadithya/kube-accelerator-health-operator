// Package logfields registers the JSON log format of the binaries. It is the JSON format of k8s.io/component-base,
// with constant fields on each line, as NVSentinel adds the module and the version to each line. A main imports it in
// place of k8s.io/component-base/logs/json/register. The text format does not get the fields.
//
// The format is the logger of klog, so each line gets the fields: the lines of our code, of controller-runtime, of
// client-go and of k8s.io/apiserver.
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

// Set sets the keys and the values of each line of the JSON format, such as module and version. The command calls it
// before logsapi.ValidateAndApply, which creates the logger.
// NVSentinel: commons/pkg/logger/logger.go: NewStructuredLogger
func Set(keysAndValues ...any) {
	constantValues = keysAndValues
}

// Unlogged returns the keys and the values of Set when the logger does not add them to each line, as with the text
// format. Else it returns none. Thus the start line has the version in each format, and a JSON line has no key twice.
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
func (f jsonFactory) Create(c logsapi.LoggingConfiguration, o logsapi.LoggingOptions) (logr.Logger,
	logsapi.RuntimeControl) {
	logger, control := f.Factory.Create(c, o)

	inLogger.Store(true)

	return logger.WithValues(constantValues...), control
}

func init() {
	utilruntime.Must(logsapi.RegisterLogFormat(logsapi.JSONLogFormat, jsonFactory{}, logsapi.LoggingBetaOptions))
}
