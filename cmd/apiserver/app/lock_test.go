package app_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/grouplock/valkeytest"
)

// scriptCalls returns the number of the calls of the scripts of the locks in the Valkey of valkeyServer.
func scriptCalls(ctx context.Context, valkeyServer *valkeytest.Server) int {
	GinkgoHelper()

	valkeyClient := valkeyServer.Client()

	stats, err := valkeyClient.Do(ctx, valkeyClient.B().Info().Section("commandstats").Build()).ToString()
	Expect(err).NotTo(HaveOccurred())

	calls := 0

	for line := range strings.Lines(stats) {
		isScript := strings.HasPrefix(line, "cmdstat_evalsha:") || strings.HasPrefix(line, "cmdstat_eval:")
		if !isScript {
			continue
		}

		fields := strings.TrimPrefix(line[strings.Index(line, ":")+1:], "calls=")
		count, err := strconv.Atoi(fields[:strings.Index(fields, ",")])
		Expect(err).NotTo(HaveOccurred())

		calls += count
	}

	return calls
}

var _ = Describe("The apiserver with the lock of the groups in Valkey", func() {
	It("takes and releases the lock for the writes of a report, with the flags of the chart", func(ctx SpecContext) {
		valkeyServer, err := valkeytest.Start(ctx, valkeytest.Options{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(valkeyServer.Stop)

		passwordFile := filepath.Join(GinkgoT().TempDir(), "password")
		Expect(os.WriteFile(passwordFile, []byte(valkeyServer.Password+"\n"), 0o600)).To(Succeed())

		full := startFullServer(
			ctx,
			apiservertesting.Options{MongoDB: replicaSet},
			"--mongodb-database="+replicaSet.NewDatabase(),
			"--valkey-address="+valkeyServer.Address,
			"--valkey-password-file="+passwordFile,
		)

		node := newNode(ctx)
		Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())

		Expect(scriptCalls(ctx, valkeyServer)).To(
			BeNumerically(">=", 4),
			"the take and the release of the lock for the Incident and for its report",
		)
	})

	It("stops the start for a password that Valkey refuses, with an error that names the cause", func(ctx SpecContext) {
		valkeyServer, err := valkeytest.Start(ctx, valkeytest.Options{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(valkeyServer.Stop)

		passwordFile := filepath.Join(GinkgoT().TempDir(), "password")
		Expect(os.WriteFile(passwordFile, []byte("another-password\n"), 0o600)).To(Succeed())

		err = tryStartServer(
			ctx,
			apiservertesting.Options{Full: true, MongoDB: replicaSet},
			"--mongodb-database="+replicaSet.NewDatabase(),
			"--valkey-address="+valkeyServer.Address,
			"--valkey-password-file="+passwordFile,
		)
		Expect(err).To(MatchError(And(ContainSubstring("failed to connect to Valkey"), ContainSubstring("WRONGPASS"))))
	})
})
