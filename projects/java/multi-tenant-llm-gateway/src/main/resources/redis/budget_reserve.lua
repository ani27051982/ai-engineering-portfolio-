-- Reserve tokens from a tenant's monthly budget, atomically across replicas.
-- KEYS[1]  counter of tokens used this month
-- ARGV[1]  tokens to reserve (the prompt estimate)
-- ARGV[2]  monthly budget
-- Returns {1, used after reserving} | {0, used} when over budget | {-1, 0} when the counter is
-- missing (the caller seeds it from Postgres with SET NX and calls again)
local used = redis.call('GET', KEYS[1])
if not used then
  return {-1, 0}
end
used = tonumber(used)
local estimate = tonumber(ARGV[1])
if used + estimate > tonumber(ARGV[2]) then
  return {0, used}
end
return {1, redis.call('INCRBY', KEYS[1], estimate)}
