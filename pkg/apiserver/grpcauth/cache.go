package grpcauth

import (
	"crypto/sha256"
	"time"

	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/utils/clock"
)

const (
	// cacheMaxEntries is the default number of the verdicts of the cache, so that its memory has a limit.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheMaxEntries
	cacheMaxEntries = 4096

	// cacheTTL is the time that the cache keeps a verdict, as in the webhook authenticator of the kube-apiserver.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheTTL
	cacheTTL = 2 * time.Minute
)

// verdictCache keeps the accepted verdicts by the hash of their token, and no refusal.
// NVSentinel: commons/pkg/grpcauth/cache.go: verdictCache
type verdictCache struct {
	// entries are the identities of the accepted tokens, each with its expiry.
	entries *cache.LRUExpireCache
}

// newVerdictCache returns a cache of at most maxEntries verdicts, with the LRU cache of apimachinery.
// NVSentinel: commons/pkg/grpcauth/cache.go: newVerdictCache
func newVerdictCache(maxEntries int, c clock.PassiveClock) *verdictCache {
	return &verdictCache{entries: cache.NewLRUExpireCacheWithClock(maxEntries, c)}
}

// get returns a copy of the identity of the token, when the cache has a verdict of it that did not expire.
// NVSentinel: commons/pkg/grpcauth/cache.go: verdictCache.get
func (c *verdictCache) get(token string) (*Identity, bool) {
	value, ok := c.entries.Get(sha256.Sum256([]byte(token)))
	if !ok {
		return nil, false
	}

	identity, ok := value.(*Identity)
	if !ok {
		return nil, false
	}

	return identity.Clone(), true
}

// put keeps a copy of the identity of the token for cacheTTL.
// NVSentinel: commons/pkg/grpcauth/cache.go: verdictCache.put
func (c *verdictCache) put(token string, identity *Identity) {
	c.entries.Add(sha256.Sum256([]byte(token)), identity.Clone(), cacheTTL)
}
