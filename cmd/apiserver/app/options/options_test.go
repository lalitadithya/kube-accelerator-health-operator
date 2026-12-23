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

// address is the flag of the address of the incident gRPC API for the preflight checks, as in the chart.
const address = "--incident-service-address=apiserver.kube-accelerator-health-operator.svc:50051"

// parse returns the completed options of address and args.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	s := NewServerRunOptions()
	Expect(flagSet(s).Parse(append([]string{address}, args...))).To(Succeed())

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

	It("reject an address of the incident gRPC API for the preflight checks that is empty or not host:port", func() {
		for _, bad := range []string{"", "apiserver.kube-accelerator-health-operator.svc", ":50051"} {
			Expect(parse("--incident-service-address="+bad).Validate()).To(ConsistOf(MatchError(ContainSubstring(
				"--incident-service-address must be host:port"))), bad)
		}
	})

	It("accept a gRPC connection with no read buffer, and reject a negative read buffer and no call in flight",
		func() {
			Expect(parse("--grpc-read-buffer-bytes=0").Validate()).To(BeEmpty())
			Expect(parse("--grpc-read-buffer-bytes=-1", "--grpc-max-calls-in-flight=0").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--grpc-read-buffer-bytes must be 0 or more, got -1")),
				MatchError(ContainSubstring("--grpc-max-calls-in-flight must be positive, got 0"))))
		})

	It("reject no audience, and a privileged service account that is not <namespace>:<name>", func() {
		Expect(parse("--grpc-token-audience=", "--grpc-privileged-service-accounts=switch-monitor").Validate()).
			To(ConsistOf(
				MatchError(ContainSubstring("--grpc-token-audience must not be empty")),
				MatchError(And(ContainSubstring("failed to parse --grpc-privileged-service-accounts: "),
					ContainSubstring(`the service account "switch-monitor" must be <namespace>:<name>`)))))

		Expect(parse("--grpc-privileged-service-accounts=Monitoring:switch-monitor").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("is not the username of a service account"))))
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
