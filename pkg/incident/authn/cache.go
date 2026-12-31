package authn

import (
	"crypto/sha256"

	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/utils/clock"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// verdictCache keeps the accepted verdicts and the refusals of the TokenReviews, by the hash of their token.
// NVSentinel: commons/pkg/grpcauth/cache.go: verdictCache
type verdictCache struct {
	// entries are the identities of the accepted tokens, each with its expiry.
	entries *cache.LRUExpireCache

	// refusals are the refusals of the denied tokens, each with its expiry, apart so that they evict no identity.
	refusals *cache.LRUExpireCache
}

// newVerdictCache returns a cache of at most maxEntries verdicts and refusals, with the LRU cache of apimachinery.
// NVSentinel: commons/pkg/grpcauth/cache.go: newVerdictCache
func newVerdictCache(maxEntries int, cacheClock clock.PassiveClock) *verdictCache {
	return &verdictCache{
		entries:  cache.NewLRUExpireCacheWithClock(maxEntries, cacheClock),
		refusals: cache.NewLRUExpireCacheWithClock(maxEntries, cacheClock),
	}
}

// refusal returns the refusal of the token that the cache keeps and that did not expire, or nil.
func (c *verdictCache) refusal(token string) error {
	value, ok := c.refusals.Get(sha256.Sum256([]byte(token)))
	if !ok {
		return nil
	}

	refusal, _ := value.(error)

	return refusal
}

// deny keeps the refusal of the token for AuthDeniedTTL.
func (c *verdictCache) deny(token string, refusal error) {
	c.refusals.Add(sha256.Sum256([]byte(token)), refusal, sharedtypes.AuthDeniedTTL)
}

// get returns a copy of the identity of the token, when the cache has a verdict of it that did not expire.
// NVSentinel: commons/pkg/grpcauth/cache.go: verdictCache.get
func (c *verdictCache) get(token string) (*Identity, bool) {
	value, ok := c.entries.Get(sha256.Sum256([]byte(token)))
	if !ok {
		return nil, false
	}

	identity, _ := value.(Identity)

	return &identity, true
}

// put keeps a copy of the identity of the token for AuthAllowedTTL.
// NVSentinel: commons/pkg/grpcauth/cache.go: verdictCache.put
func (c *verdictCache) put(token string, identity *Identity) {
	c.entries.Add(sha256.Sum256([]byte(token)), *identity, sharedtypes.AuthAllowedTTL)
}
