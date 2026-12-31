package valkeytest

const (
	// Image is the image of the containers.
	//
	//renovate:datasource=docker depName=docker.io/valkey/valkey
	Image = "docker.io/valkey/valkey:9.0.9@sha256:81b77c3a752eb99f0f7dcf8a3d02597417746bda602a8ecf07d0f156c956b1fa"

	// Label marks the containers of the tests.
	Label = "kube-accelerator-health-operator.test=valkey"
)

// containerPort is the port of Valkey in the container.
const containerPort = "6379"

// Options select the Valkey of a Server.
type Options struct {
	// TLSDir holds the CA, the certificate and the key of a server of TLS only, or is empty for no TLS.
	TLSDir string
}
