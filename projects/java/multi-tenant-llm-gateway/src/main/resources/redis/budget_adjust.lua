-- Settle or release a reservation: replace what the counter holds for it by the tokens really used.
-- KEYS[1]  counter of tokens used this month
-- KEYS[2]  open reservations in that counter (hash: reservation id, tokens)
-- ARGV[1]  reservation id; one that the counter does not hold counts as 0 tokens
-- ARGV[2]  tokens used (0 releases the reservation)
-- Returns 1, or 0 when the counter is missing (Redis lost its data): the caller seeds it with its
-- expiry instead, because INCRBY would create a counter that starts at zero and never expires
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('DEL', KEYS[2])
  return 0
end
local held = tonumber(redis.call('HGET', KEYS[2], ARGV[1]) or '0')
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('INCRBY', KEYS[1], tonumber(ARGV[2]) - held)
return 1
