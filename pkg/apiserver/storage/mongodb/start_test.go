package mongodb

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var _ = Describe("The start of a client of MongoDB", func() {
	It("pings the primary again each second until it answers, within the start timeout", func(ctx SpecContext) {
		Expect(server.FailCommand(ctx, 2, []string{"ping"}, bson.D{{Key: "errorCode", Value: codeBadValue}})).
			To(Succeed())
		DeferCleanup(server.FailCommandOff)

		started, err := Connect(ctx, server.URI, clientTimeout, WithStartTimeout(eventuallyTimeout))
		Expect(err).NotTo(HaveOccurred())
		Expect(Disconnect(started)).To(Succeed())
	})
})
