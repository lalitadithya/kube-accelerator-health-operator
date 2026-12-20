package version

// NVSentinel: fault-quarantine/main.go: version

// version is the version of the product, or dev when the build did not set it.
var version = "dev"

// Get returns the version of the product: the value of the build, or dev.
func Get() string {
	return version
}
