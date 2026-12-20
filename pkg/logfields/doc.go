// Package logfields registers the JSON log format of the binaries: the JSON format of k8s.io/component-base, with
// constant fields on each line.
//
// NVSentinel adds the module and the version to each line, and this package does the same. A command imports it in
// place of k8s.io/component-base/logs/json/register, and calls Set before logsapi.ValidateAndApply creates the
// logger. The format is the logger of klog, so each line gets the fields: the lines of our code, of controller-runtime,
// of client-go and of k8s.io/apiserver.
//
// The text format does not get the fields, so Unlogged gives them to the start line in that format only. Thus the
// start line has the version in each format, and a JSON line has no key twice.
package logfields
