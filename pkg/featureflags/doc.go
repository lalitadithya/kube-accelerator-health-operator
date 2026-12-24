// Package featureflags exports the boolean options of each binary as the gauge accelerator_health_feature_flag_enabled.
//
// Each binary registers Metrics in the registry of its /metrics, and calls Set for each of its boolean options at its
// start. The gauge has the labels service, the binary, and flag, the name of the command-line flag. Its value is 1 when
// the option is on, and 0 when it is off. A fleet dashboard thus shows the options of each install.
//
// The policies hold most options of the pipeline, not the flags. The apiserver also exports its rate limits with the
// gauge accelerator_health_grpc_rate_limit_enabled.
package featureflags
