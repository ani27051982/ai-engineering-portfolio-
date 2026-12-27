-- Reserve tokens from a tenant's monthly budget, atomically across replicas.
-- KEYS[1]  counter of tokens used this month
-- KEYS[2]  open reservations in that counter (hash: reservation id, tokens), same expiry
-- ARGV[1]  tokens to reserve (the prompt estimate)
-- ARGV[2]  monthly budget
-- ARGV[3]  reservation id
-- Returns {1, used after reserving} | {0, used} when over budget | {-1, 0} when the counter is
-- missing (the caller seeds it from Postgres with SET NX and calls again)
local used = redis.call('GET', KEYS[1])
if not used then
  redis.call('DEL', KEYS[2])
  return {-1, 0}
end
used = tonumber(used)
if redis.call('HEXISTS', KEYS[2], ARGV[3]) == 1 then
  return {1, used} -- the client sent the command again after a reconnect
end
local estimate = tonumber(ARGV[1])
if used + estimate > tonumber(ARGV[2]) then
  return {0, used}
end
redis.call('HSET', KEYS[2], ARGV[3], ARGV[1])
local ttl = redis.call('PTTL', KEYS[1])
if ttl > 0 then
  redis.call('PEXPIRE', KEYS[2], ttl)
end
return {1, redis.call('INCRBY', KEYS[1], estimate)}
