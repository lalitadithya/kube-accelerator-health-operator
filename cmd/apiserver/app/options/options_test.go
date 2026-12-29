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

// flagSet returns the flags of runOptions in one flag set.
func flagSet(runOptions *ServerRunOptions) *pflag.FlagSet {
	fs := pflag.NewFlagSet("apiserver", pflag.ContinueOnError)

	for _, namedFlagSet := range runOptions.Flags().FlagSets {
		fs.AddFlagSet(namedFlagSet)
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

// The flags of the PostgreSQL mode, as in the chart.
const (
	// postgreSQLURIFile is the flag of the file of the connection string.
	postgreSQLURIFile = "--postgresql-uri-file=/var/run/apiserver/postgresql/uri"
	// schema is the flag of the schema.
	schema = "--postgresql-schema=accelerator_health"
	// sslMode is the flag of the sslmode.
	sslMode = "--postgresql-sslmode=verify-full"
	// statementsFile is the flag of the statements file.
	statementsFile = "--postgresql-statements-file=/etc/accelerator-health/postgresql/statements.yaml"
)

// The flags that the chart always sets.
const (
	// socket is the flag of the socket of the incident relay for the preflight checks.
	socket = "--incident-relay-socket=/var/run/accelerator-health/incident-service.sock"
	// namespace is the flag of the namespace of the Roles of the callers of the incident gRPC API.
	namespace = "--grpc-authorization-namespace=kube-accelerator-health-operator"
)

// bothInDatabase are the flags that put the Incidents and the IncidentReports in the database, as the chart does.
var bothInDatabase = []string{"--incidents-storage=database", "--history-storage=database"}

// parseDatabase returns the completed options of args, with the Incidents and the IncidentReports in the database.
func parseDatabase(args ...string) CompletedOptions {
	GinkgoHelper()

	return parse(append(args, bothInDatabase...)...)
}

// parse returns the completed options of socket, namespace and args.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	runOptions := NewServerRunOptions()
	Expect(flagSet(runOptions).Parse(append([]string{socket, namespace}, args...))).To(Succeed())

	completed, err := runOptions.Complete()
	Expect(err).NotTo(HaveOccurred())

	return completed
}

var _ = Describe("The options of the apiserver", func() {
	It("need no storage in the CRD mode, and refuse a flag of MongoDB with no file of the connection string",
		func() {
			Expect(parse().Validate()).To(BeEmpty())
			Expect(parseDatabase(uriFile, database).Validate()).To(BeEmpty())
			Expect(parse(database).Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--mongodb-database needs --mongodb-uri-file")),
			))
		},
	)

	It("put the Incidents and the IncidentReports in a database only with a database, refuse the history of the "+
		"Incidents of a database as custom resources, and refuse a database that keeps no resource",
		func() {
			history := []string{"--history-enabled", "--history-storage=database"}
			incidents := "--incidents-storage=database"

			Expect(parse("--history-enabled").Validate()).To(BeEmpty())
			Expect(parse(append([]string{uriFile, database}, history...)...).Validate()).To(BeEmpty())
			Expect(parse(append([]string{uriFile, database, incidents}, history...)...).Validate()).To(BeEmpty())
			Expect(parse(uriFile, database, incidents).Validate()).To(BeEmpty())
			Expect(parse(uriFile, database, incidents, "--history-enabled").Validate()).To(ConsistOf(
				MatchError(ContainSubstring(
					"--history-enabled with --incidents-storage=database needs --history-storage=database",
				)),
			))
			Expect(parse(uriFile, database, "--history-enabled").Validate()).To(ConsistOf(
				MatchError(ContainSubstring(
					"--mongodb-uri-file and --postgresql-uri-file need --incidents-storage=database or " +
						"--history-storage=database",
				)),
			))
			Expect(parse(incidents, "--history-storage=database").Validate()).To(ConsistOf(
				MatchError(ContainSubstring(
					"--incidents-storage=database needs --mongodb-uri-file or --postgresql-uri-file",
				)),
				MatchError(ContainSubstring("--history-storage=database needs --mongodb-uri-file or --postgresql-uri-file")),
			))
			Expect(parse("--incidents-storage=etcd", "--history-storage=").Validate()).To(ConsistOf(
				MatchError(ContainSubstring(`--incidents-storage must be crd or database, got "etcd"`)),
				MatchError(ContainSubstring(`--history-storage must be crd or database, got ""`)),
			))
		},
	)

	It("take the webhook of the Incidents in the CRD mode, open its path to the kube-apiserver, and refuse it with "+
		"the Incidents in a database",
		func() {
			webhook := parse("--incident-webhook-enabled")
			Expect(webhook.Validate()).To(BeEmpty())
			Expect(webhook.RecommendedOptions.Authorization.AlwaysAllowPaths).To(ContainElement("/incidents/validate"))
			Expect(parse().RecommendedOptions.Authorization.AlwaysAllowPaths).NotTo(ContainElement("/incidents/validate"))
			Expect(parseDatabase(uriFile, database, "--incident-webhook-enabled").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--incident-webhook-enabled needs --incidents-storage=crd")),
			))
		},
	)

	It("reject the MongoDB mode with no database, a database name that MongoDB refuses, no timeout, or a negative "+
		"start timeout",
		func() {
			Expect(parseDatabase("--mongodb-uri-file=/uri").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--mongodb-database is necessary with --mongodb-uri-file")),
			))

			errs := parseDatabase(
				"--mongodb-uri-file=/uri",
				"--mongodb-database=a.b",
				"--mongodb-timeout=0s",
				"--mongodb-start-timeout=-1s",
			).Validate()
			Expect(errs).To(ConsistOf(
				MatchError(ContainSubstring(`--mongodb-database "a.b" is not a database name of MongoDB`)),
				MatchError(ContainSubstring("--mongodb-timeout must be positive")),
				MatchError(ContainSubstring("--mongodb-start-timeout must not be negative")),
			))
		},
	)

	It("reject a client certificate of MongoDB with no key, a key with no certificate, and TLS files with no file "+
		"of the connection string",
		func() {
			validTLS := parseDatabase(
				uriFile,
				database,
				"--mongodb-ca-file=/ca.crt",
				"--mongodb-cert-file=/tls.crt",
				"--mongodb-key-file=/tls.key",
			)
			Expect(validTLS.Validate()).To(BeEmpty())
			Expect(parseDatabase(uriFile, database, "--mongodb-ca-file=/ca.crt").Validate()).To(BeEmpty())
			Expect(parseDatabase(uriFile, database, "--mongodb-cert-file=/tls.crt").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--mongodb-cert-file needs --mongodb-key-file")),
			))
			Expect(parseDatabase(uriFile, database, "--mongodb-key-file=/tls.key").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--mongodb-key-file needs --mongodb-cert-file")),
			))
			Expect(parse("--mongodb-ca-file=/ca.crt").Validate()).To(ConsistOf(
				MatchError(ContainSubstring(
					"--mongodb-ca-file, --mongodb-cert-file and --mongodb-key-file need --mongodb-uri-file",
				)),
			))
		},
	)

	It("take the lock of the groups in Valkey only with MongoDB, with a password file and a positive TTL",
		func() {
			lock := []string{"--valkey-address=valkey:6379", "--valkey-password-file=/var/run/apiserver/valkey/password"}
			mongoDBLock := append([]string{uriFile, database}, lock...)

			Expect(parseDatabase(mongoDBLock...).Validate()).To(BeEmpty())
			Expect(parseDatabase(append(mongoDBLock, "--valkey-ca-file=/ca.crt")...).Validate()).To(BeEmpty())
			Expect(parseDatabase(uriFile, database, "--valkey-address=valkey:6379").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--valkey-address needs --valkey-password-file")),
			))
			Expect(parseDatabase(uriFile, database, "--valkey-ca-file=/ca.crt").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--valkey-password-file and --valkey-ca-file need --valkey-address")),
			))
			Expect(parseDatabase(append(mongoDBLock, "--valkey-lock-ttl=0s")...).Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--valkey-lock-ttl must be positive")),
			))
			Expect(parse(lock...).Validate()).To(ConsistOf(
				MatchError(ContainSubstring(
					"--valkey-address, --valkey-password-file and --valkey-ca-file need --mongodb-uri-file",
				)),
			))
		},
	)

	It("reject the MongoDB mode and the PostgreSQL mode together, and a flag of PostgreSQL with no file of the "+
		"connection string",
		func() {
			Expect(parseDatabase(postgreSQLURIFile, statementsFile, schema, sslMode).Validate()).To(BeEmpty())
			bothModes := parseDatabase(uriFile, database, postgreSQLURIFile, statementsFile, schema, sslMode)
			Expect(bothModes.Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--mongodb-uri-file and --postgresql-uri-file exclude each other")),
			))

			unusedFlags := parse(schema, sslMode, statementsFile, "--postgresql-ca-file=/ca.crt").Validate()
			Expect(unusedFlags).To(ConsistOf(
				MatchError(ContainSubstring("--postgresql-schema needs --postgresql-uri-file")),
				MatchError(ContainSubstring("--postgresql-sslmode needs --postgresql-uri-file")),
				MatchError(ContainSubstring(
					"--postgresql-ca-file, --postgresql-cert-file and --postgresql-key-file need --postgresql-uri-file",
				)),
				MatchError(ContainSubstring("--postgresql-statements-file needs --postgresql-uri-file")),
			))
		},
	)

	It("reject the PostgreSQL mode with no schema, sslmode or statements file, a schema name that PostgreSQL refuses, "+
		"an unknown sslmode, or a timeout or a limit of the pool out of range",
		func() {
			Expect(parseDatabase(postgreSQLURIFile).Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--postgresql-schema is necessary with --postgresql-uri-file")),
				MatchError(ContainSubstring("--postgresql-sslmode is necessary with --postgresql-uri-file")),
				MatchError(ContainSubstring("--postgresql-statements-file is necessary with --postgresql-uri-file")),
			))

			errs := parseDatabase(
				postgreSQLURIFile,
				statementsFile,
				"--postgresql-schema=pg_catalog",
				"--postgresql-sslmode=verify",
				"--postgresql-timeout=0s",
				"--postgresql-connect-timeout=0s",
				"--postgresql-start-timeout=-1s",
				"--postgresql-max-open-connections=0",
				"--postgresql-max-idle-connections=-1",
				"--postgresql-connection-lifetime=0s",
			).Validate()
			Expect(errs).To(ConsistOf(
				MatchError(ContainSubstring(`--postgresql-schema "pg_catalog" is not a schema name of PostgreSQL`)),
				MatchError(ContainSubstring(`--postgresql-sslmode "verify" is not one of`)),
				MatchError(ContainSubstring("--postgresql-timeout must be positive")),
				MatchError(ContainSubstring("--postgresql-connect-timeout must be positive")),
				MatchError(ContainSubstring("--postgresql-start-timeout must not be negative")),
				MatchError(ContainSubstring("--postgresql-max-open-connections must be positive")),
				MatchError(ContainSubstring("--postgresql-max-idle-connections must be from 0 to")),
				MatchError(ContainSubstring("--postgresql-connection-lifetime must be positive")),
			))

			moreIdleThanOpen := parseDatabase(
				postgreSQLURIFile,
				statementsFile,
				schema,
				sslMode,
				"--postgresql-max-idle-connections=26",
			)
			Expect(moreIdleThanOpen.Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--postgresql-max-idle-connections must be from 0 to")),
			))
		},
	)

	It("accept each sslmode of PostgreSQL, and reject a client certificate with no key, a key with no certificate, "+
		"and TLS files with the sslmode disable",
		func() {
			for _, mode := range []string{"disable", "allow", "prefer", "require", "verify-ca", "verify-full"} {
				modeOptions := parseDatabase(postgreSQLURIFile, statementsFile, schema, "--postgresql-sslmode="+mode)
				Expect(modeOptions.Validate()).To(BeEmpty(), mode)
			}

			validTLS := parseDatabase(
				postgreSQLURIFile,
				statementsFile,
				schema,
				sslMode,
				"--postgresql-ca-file=/ca.crt",
				"--postgresql-cert-file=/tls.crt",
				"--postgresql-key-file=/tls.key",
			)
			Expect(validTLS.Validate()).To(BeEmpty())
			certificateOnly := parseDatabase(
				postgreSQLURIFile,
				statementsFile,
				schema,
				sslMode,
				"--postgresql-cert-file=/tls.crt",
			)
			Expect(certificateOnly.Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--postgresql-cert-file needs --postgresql-key-file")),
			))

			keyOnly := parseDatabase(
				postgreSQLURIFile,
				statementsFile,
				schema,
				sslMode,
				"--postgresql-key-file=/tls.key",
			)
			Expect(keyOnly.Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--postgresql-key-file needs --postgresql-cert-file")),
			))

			noTLS := parseDatabase(
				postgreSQLURIFile,
				statementsFile,
				schema,
				"--postgresql-sslmode=disable",
				"--postgresql-ca-file=/ca.crt",
			)
			Expect(noTLS.Validate()).To(ConsistOf(
				MatchError(ContainSubstring(
					"--postgresql-ca-file, --postgresql-cert-file and --postgresql-key-file need an sslmode with TLS",
				)),
			))
		},
	)

	It("reject a socket of the incident relay for the preflight checks that is empty, relative, not clean or the "+
		"root folder",
		func() {
			for _, bad := range []string{"", "incident-service.sock", "/var/run/accelerator-health/", "/"} {
				Expect(parse("--incident-relay-socket="+bad).Validate()).To(
					ConsistOf(MatchError(ContainSubstring("--incident-relay-socket must be the absolute path of a file"))),
					bad,
				)
			}
		},
	)

	It("accept a gRPC connection with no read buffer, and reject a negative read buffer and no call in flight",
		func() {
			Expect(parse("--grpc-read-buffer-bytes=0").Validate()).To(BeEmpty())
			Expect(parse("--grpc-read-buffer-bytes=-1", "--grpc-max-calls-in-flight=0").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--grpc-read-buffer-bytes must be 0 or more, got -1")),
				MatchError(ContainSubstring("--grpc-max-calls-in-flight must be positive, got 0")),
			))
		},
	)

	It("take the limits of the gRPC connections, and reject a limit that is not positive", func() {
		Expect(parse(
			"--grpc-max-connection-age-grace=1m",
			"--grpc-connection-timeout=5s",
			"--grpc-max-concurrent-streams=10",
			"--grpc-max-header-list-bytes=8192",
			"--grpc-keepalive-min-time=1m",
			"--grpc-keepalive-permit-without-stream",
		).Validate()).To(BeEmpty())
		Expect(parse(
			"--grpc-max-connection-age-grace=0s",
			"--grpc-connection-timeout=0s",
			"--grpc-max-concurrent-streams=0",
			"--grpc-max-header-list-bytes=0",
			"--grpc-keepalive-min-time=0s",
		).Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-max-connection-age-grace must be positive, got 0s")),
			MatchError(ContainSubstring("--grpc-connection-timeout must be positive, got 0s")),
			MatchError(ContainSubstring("--grpc-max-concurrent-streams must be positive, got 0")),
			MatchError(ContainSubstring("--grpc-max-header-list-bytes must be positive, got 0")),
			MatchError(ContainSubstring("--grpc-keepalive-min-time must be positive, got 0s")),
		))
	})

	It("reject a retention of the history that is not positive", func() {
		Expect(parse("--history-retention=0s").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--history-retention must be positive, got 0s")),
		))
	})

	It("reject no audience, and no namespace or a bad namespace of the Roles of the callers", func() {
		Expect(parse("--grpc-token-audience=", "--grpc-authorization-namespace=").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-token-audience must not be empty")),
			MatchError(ContainSubstring(`--grpc-authorization-namespace must be the name of a namespace, got ""`)),
		))

		Expect(parse("--grpc-authorization-namespace=Kube-Accelerator-Health").Validate()).To(ConsistOf(
			MatchError(ContainSubstring(
				`--grpc-authorization-namespace must be the name of a namespace, got "Kube-Accelerator-Health"`,
			)),
		))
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
				Expect(parse("--incident-controller-service-account="+bad).Validate()).To(
					ConsistOf(MatchError(And(
						ContainSubstring("failed to parse --incident-controller-service-account: "),
						ContainSubstring(message),
					))),
					bad,
				)
			}
		},
	)
})
