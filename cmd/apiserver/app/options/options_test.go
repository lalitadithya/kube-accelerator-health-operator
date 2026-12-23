package options

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
)

// TestOptions runs the specs of the options of the apiserver. They need no API server.
func TestOptions(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Options Suite")
}

// flagSet returns the flags of s in one flag set.
func flagSet(s *ServerRunOptions) *pflag.FlagSet {
	fs := pflag.NewFlagSet("apiserver", pflag.ContinueOnError)

	for _, f := range s.Flags().FlagSets {
		fs.AddFlagSet(f)
	}

	return fs
}

// The flags of the MongoDB mode, as in the chart.
const (
	// uriFile is the flag of the file of the connection string.
	uriFile = "--mongodb-uri-file=/var/run/apiserver/mongodb/uri"
	// database is the flag of the database.
	database = "--mongodb-database=accelerator-health"
)

// The flags that the chart always sets.
const (
	// socket is the flag of the socket of the incident relay for the preflight checks.
	socket = "--incident-relay-socket=/var/run/accelerator-health/incident-service.sock"
	// namespace is the flag of the namespace of the Roles of the callers of the incident gRPC API.
	namespace = "--grpc-authorization-namespace=kube-accelerator-health-operator"
)

// parse returns the completed options of socket, namespace and args.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	s := NewServerRunOptions()
	Expect(flagSet(s).Parse(append([]string{socket, namespace}, args...))).To(Succeed())

	completed, err := s.Complete()
	Expect(err).NotTo(HaveOccurred())

	return completed
}

var _ = Describe("The options of the apiserver", func() {
	It("need no storage in the CRD mode, and refuse a flag of MongoDB with no file of the connection string",
		func() {
			Expect(parse().Validate()).To(BeEmpty())
			Expect(parse(uriFile, database).Validate()).To(BeEmpty())
			Expect(parse(database).Validate()).To(ConsistOf(MatchError(ContainSubstring(
				"--mongodb-database needs --mongodb-uri-file: with no file, the apiserver keeps nothing in MongoDB"))))
		})

	It("reject the MongoDB mode with no database, a database name that MongoDB refuses, or no timeout", func() {
		Expect(parse("--mongodb-uri-file=/uri").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--mongodb-database is necessary with --mongodb-uri-file"))))
		Expect(parse("--mongodb-uri-file=/uri", "--mongodb-database=a.b",
			"--mongodb-timeout=0s").Validate()).To(ConsistOf(
			MatchError(ContainSubstring(`--mongodb-database "a.b" is not a database name of MongoDB`)),
			MatchError(ContainSubstring("--mongodb-timeout must be more than 0"))))
	})

	It("reject a client certificate of MongoDB with no key, a key with no certificate, and TLS files with no file "+
		"of the connection string", func() {
		Expect(parse(uriFile, database, "--mongodb-ca-file=/ca.crt", "--mongodb-cert-file=/tls.crt",
			"--mongodb-key-file=/tls.key").Validate()).To(BeEmpty())
		Expect(parse(uriFile, database, "--mongodb-ca-file=/ca.crt").Validate()).To(BeEmpty())
		Expect(parse(uriFile, database, "--mongodb-cert-file=/tls.crt").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--mongodb-cert-file needs --mongodb-key-file"))))
		Expect(parse(uriFile, database, "--mongodb-key-file=/tls.key").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--mongodb-key-file needs --mongodb-cert-file"))))
		Expect(parse("--mongodb-ca-file=/ca.crt").Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"--mongodb-ca-file, --mongodb-cert-file and --mongodb-key-file need --mongodb-uri-file"))))
	})

	It("reject a socket of the incident relay for the preflight checks that is empty, relative, not clean or the "+
		"root folder", func() {
		for _, bad := range []string{"", "incident-service.sock", "/var/run/accelerator-health/", "/"} {
			Expect(parse("--incident-relay-socket="+bad).Validate()).To(ConsistOf(MatchError(ContainSubstring(
				"--incident-relay-socket must be the absolute path of a file"))), bad)
		}
	})

	It("accept a gRPC connection with no read buffer, and reject a negative read buffer and no call in flight",
		func() {
			Expect(parse("--grpc-read-buffer-bytes=0").Validate()).To(BeEmpty())
			Expect(parse("--grpc-read-buffer-bytes=-1", "--grpc-max-calls-in-flight=0").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--grpc-read-buffer-bytes must be 0 or more, got -1")),
				MatchError(ContainSubstring("--grpc-max-calls-in-flight must be positive, got 0"))))
		})

	It("reject no audience, and no namespace or a bad namespace of the Roles of the callers", func() {
		Expect(parse("--grpc-token-audience=", "--grpc-authorization-namespace=").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-token-audience must not be empty")),
			MatchError(ContainSubstring(`--grpc-authorization-namespace must be the name of a namespace, got ""`))))

		Expect(parse("--grpc-authorization-namespace=Kube-Accelerator-Health").Validate()).To(ConsistOf(
			MatchError(ContainSubstring(`--grpc-authorization-namespace must be the name of a namespace, got ` +
				`"Kube-Accelerator-Health"`))))
	})

	It("take the service account of the incident controller as <namespace>:<name>, and refuse each other value",
		func() {
			const account = "kube-accelerator-health-operator:incident-controller"

			completed := parse("--incident-controller-service-account=" + account)
			Expect(completed.IncidentControllerServiceAccount).To(Equal(account))
			Expect(completed.Validate()).To(BeEmpty())

			for bad, message := range map[string]string{
				"incident-controller":          `"incident-controller" must be <namespace>:<name>`,
				"operator:incident:controller": `"operator:incident:controller" must be <namespace>:<name>`,
				"Operator:incident-controller": "is not the username of a service account",
				":incident-controller":         "is not the username of a service account",
				"operator:Incident-Controller": "is not the username of a service account",
			} {
				Expect(parse("--incident-controller-service-account="+bad).Validate()).To(ConsistOf(MatchError(And(
					ContainSubstring("failed to parse --incident-controller-service-account: "),
					ContainSubstring(message)))), bad)
			}
		})
})
