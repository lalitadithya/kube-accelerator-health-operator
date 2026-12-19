package robustness

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
)

// readSamples is the number of the reads of each kind in each measurement.
const readSamples = 300

// The measurement of the reads of the consistent reads of the storage layer, and of the linearizable reads that a
// change of them would add. A consistent get, the reads again of an update or a delete, and a consistent list of the
// store read a majority snapshot. A read of the counter with the read concern linearizable shows that the primary
// still has its role. The measurement runs on a replica set of three containers, with no writes and with one writer.
var _ = Describe("The reads of the storage layer on a MongoDB replica set", Label("benchmark"), Ordered, func() {
	var replicaSet *mongodbtest.ReplicaSet

	BeforeAll(func(ctx SpecContext) {
		var err error

		replicaSet, err = mongodbtest.StartReplicaSet(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(replicaSet.Stop)
	})

	It("measures the p50 and the p99 of each read, with no writes and with one writer", func(ctx SpecContext) {
		r := newRun(ctx, replicaSet, 1)
		r.seed(ctx)

		s := r.servers[0]
		s.startCache(ctx)

		client, err := mongodb.Connect(ctx, replicaSet.URI, clientTimeout)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { Expect(mongodb.Disconnect(client)).To(Succeed()) })

		linearizable := options.Collection().SetReadConcern(readconcern.Linearizable())
		objects := client.Database(r.database).Collection("pods_objects", linearizable)
		key := r.keys[0]

		reads := []struct {
			name string
			read func() error
		}{
			{"store get (majority snapshot)", func() error {
				return s.store.Get(ctx, key, storage.GetOptions{}, &example.Pod{})
			}},
			{"linearizable read of the counter", func() error {
				_, err := r.reference.Revision(ctx)

				return err
			}},
			{"linearizable read of one document", func() error {
				return objects.FindOne(ctx, bson.D{{Key: "_id", Value: hex.EncodeToString([]byte(key))}}).Err()
			}},
			{"store list (majority snapshot)", func() error {
				return s.store.GetList(ctx, prefix, storage.ListOptions{Recursive: true,
					Predicate: storage.Everything}, &example.PodList{})
			}},
			{"consistent list of the watch cache", func() error {
				return s.cacher.GetList(ctx, prefix, storage.ListOptions{Recursive: true,
					Predicate: storage.Everything}, &example.PodList{})
			}},
		}

		for _, load := range []string{"no writes", "one writer"} {
			stop := func() {}
			if load == "one writer" {
				stop = writeUntilStopped(ctx, s, r.keys[1])
			}

			for _, read := range reads {
				samples := make([]time.Duration, 0, readSamples)

				for range readSamples {
					start := time.Now()
					Expect(read.read()).To(Succeed(), read.name)
					samples = append(samples, time.Since(start))
				}

				slices.Sort(samples)
				line := fmt.Sprintf("%s, %s: p50 %v, p99 %v", load, read.name,
					samples[len(samples)/2].Round(10*time.Microsecond),
					samples[len(samples)*99/100].Round(10*time.Microsecond))

				AddReportEntry("read", line)
				GinkgoWriter.Println(line)
			}

			stop()
		}
	})
})

// writeUntilStopped updates key through the store of the server again and again, until the returned function stops it.
func writeUntilStopped(ctx context.Context, s *server, key string) func() {
	writeCtx, cancel := context.WithCancel(ctx)

	var (
		wg     sync.WaitGroup
		writes int
	)

	wg.Go(func() {
		defer GinkgoRecover()

		for writeCtx.Err() == nil {
			err := s.store.GuaranteedUpdate(writeCtx, key, &example.Pod{}, true, nil, storage.SimpleUpdate(
				func(in runtime.Object) (runtime.Object, error) {
					pod, ok := in.(*example.Pod)
					if !ok {
						return nil, fmt.Errorf("not a Pod: %T", in)
					}

					writes++
					pod.Namespace, pod.Name = namespace, key[len(prefix)+len(namespace)+1:]
					pod.Labels = map[string]string{tokenLabel: strconv.Itoa(writes)}

					return pod, nil
				}), nil)
			if err != nil && writeCtx.Err() == nil {
				Fail(fmt.Sprintf("the writer failed: %v", err))
			}
		}
	})

	return func() {
		cancel()
		wg.Wait()
	}
}
