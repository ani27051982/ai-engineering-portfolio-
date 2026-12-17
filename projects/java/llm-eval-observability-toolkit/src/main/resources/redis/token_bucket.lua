-- Ingest token bucket per API key, shared by every collector replica. Atomic: Redis runs the whole script at once.
-- Author: Animesh Kumar Dubey
-- KEYS[1]  bucket hash (fields: tokens, ts)
-- ARGV[1]  capacity (burst)
-- ARGV[2]  refill rate in tokens per millisecond
-- Returns {allowed (1|0), milliseconds until one token is available}
local capacity = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local t = redis.call('TIME')  -- the Redis clock, so replica clock skew does not matter
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
tokens = math.min(capacity, tokens + math.max(0, now - ts) * refill_per_ms)

local allowed = 0
local wait_ms = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  wait_ms = math.ceil((1 - tokens) / refill_per_ms)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
-- An idle bucket is full again after capacity / rate; let the key expire then.
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / refill_per_ms) + 1000)
return {allowed, wait_ms}
