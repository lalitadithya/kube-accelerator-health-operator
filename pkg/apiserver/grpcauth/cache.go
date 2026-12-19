package grpcauth

import (
	"crypto/sha256"
	"time"

	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/utils/clock"
)

const (
	// cacheMaxEntries is the default number of the verdicts of the cache. Each verdict is the token of one caller.
	// The limit stops a caller with many tokens from a growth of the cache with no end. A large cluster sets a larger
	// size with WithCacheSize.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheMaxEntries
	cacheMaxEntries = 4096

	// cacheTTL is the time that the cache keeps a verdict, for each caller. Only a TokenReview finds that the pod of a
	// token is gone. Thus the TTL is the time in which the token of a deleted pod still works. The token can be valid
	// for an hour, so the cache does not use its expiry. The TTL is the default of the cache of the webhook
	// authenticator of the kube-apiserver.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheTTL
	cacheTTL = 2 * time.Minute
)

// verdictCache keeps the successful verdicts by the hash of their token. The requests of one caller then cost one
// TokenReview in cacheTTL, and not one each. It keeps no refusal: a refused token gets a TokenReview each time.
// NVSentinel: commons/pkg/grpcauth/cache.go: verdictCache
type verdictCache struct {
	entries *cache.LRUExpireCache
}

// newVerdictCache returns a cache of at most maxEntries verdicts. The NVSentinel cache uses the LRU of
// hashicorp/golang-lru with an expiry in each entry. The LRU of apimachinery keeps the expiry itself.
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
