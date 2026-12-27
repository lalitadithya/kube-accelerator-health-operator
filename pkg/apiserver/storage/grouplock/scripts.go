package grouplock

import (
	"github.com/valkey-io/valkey-go"
)

// releaseScript deletes the lock if the token holds it, wakes the first waiter, and returns 1 for a release.
var releaseScript = valkey.NewLuaScriptRetryable(`
local lock, queue = KEYS[1], KEYS[2]
local token, wakePrefix, wakeTTL = ARGV[1], ARGV[2], ARGV[3]
if redis.call('GET', lock) ~= token then
  return 0
end
redis.call('DEL', lock)
local head = redis.call('ZRANGE', queue, 0, 0)[1]
if head then
  redis.call('RPUSH', wakePrefix .. head, 1)
  redis.call('PEXPIRE', wakePrefix .. head, wakeTTL)
end
return 1
`)

// queueScript queues the token, drops stale waiters, and sets the lock for the first waiter: it returns 1 for a take.
var queueScript = valkey.NewLuaScriptRetryable(`
local lock, queue, seen, tickets, wake = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]
local token, ttl, stale = ARGV[1], ARGV[2], tonumber(ARGV[3])
if redis.call('GET', lock) == token then
  redis.call('ZREM', queue, token)
  redis.call('HDEL', seen, token)
  redis.call('DEL', wake)
  return 1
end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
if not redis.call('ZSCORE', queue, token) then
  redis.call('ZADD', queue, redis.call('INCR', tickets), token)
end
redis.call('HSET', seen, token, now)
redis.call('PEXPIRE', queue, 10 * stale)
redis.call('PEXPIRE', seen, 10 * stale)
redis.call('PEXPIRE', tickets, 10 * stale)
local head = redis.call('ZRANGE', queue, 0, 0)[1]
while head ~= token do
  local last = tonumber(redis.call('HGET', seen, head)) or 0
  if now - last <= stale then
    return 0
  end
  redis.call('ZREM', queue, head)
  redis.call('HDEL', seen, head)
  head = redis.call('ZRANGE', queue, 0, 0)[1]
end
if not redis.call('SET', lock, token, 'NX', 'PX', ttl) then
  return 0
end
redis.call('ZREM', queue, token)
redis.call('HDEL', seen, token)
redis.call('DEL', wake)
return 1
`)

// leaveScript removes the token from the queue, wakes the first waiter if the lock is free, and returns 1 for a wake.
var leaveScript = valkey.NewLuaScriptRetryable(`
local lock, queue, seen, wake = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local token, wakePrefix, wakeTTL = ARGV[1], ARGV[2], ARGV[3]
redis.call('ZREM', queue, token)
redis.call('HDEL', seen, token)
redis.call('DEL', wake)
if redis.call('EXISTS', lock) == 1 then
  return 0
end
local head = redis.call('ZRANGE', queue, 0, 0)[1]
if head then
  redis.call('RPUSH', wakePrefix .. head, 1)
  redis.call('PEXPIRE', wakePrefix .. head, wakeTTL)
  return 1
end
return 0
`)
