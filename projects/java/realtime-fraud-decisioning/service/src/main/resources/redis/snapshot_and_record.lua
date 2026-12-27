-- One transaction against the account's history in Redis, as one atomic step across all replicas:
-- the features it sees (kept per transaction id, so a retry gets the same ones), then its own entry.
--
-- KEYS  1 sorted set of <transactionId>|<amount> by event time, 2 hash with the last device, country and time,
--       3 snapshot kept for retries of this transaction id
-- ARGV  1 '1' to return features, '0' to record only  2 transaction id  3 amount  4 event time (ms)  5 device
--       6 country  7 fingerprint of all fields  8 newest accepted event time (ms)  9 short window (ms)
--       10 long window (ms)  11 account TTL (s)  12 snapshot TTL (s)
-- Returns 'CONFLICT' when the id was used for other details, '' for record only, otherwise
--       count1h sum1h count24h sum24h deviceChange countryMismatch firstSeen
--
-- Author: Animesh Kumar Dubey
local txns, profile, kept_key = KEYS[1], KEYS[2], KEYS[3]
local ts, newest_accepted, long_window = tonumber(ARGV[4]), tonumber(ARGV[8]), tonumber(ARGV[10])

local last = redis.call('HMGET', profile, 'lastSeen', 'lastDeviceId', 'lastCountry')
local last_seen = last[1] and tonumber(last[1])
if last_seen and last_seen > newest_accepted then
  -- Written before future timestamps were refused. It would empty the windows for good, so start over.
  redis.call('ZREMRANGEBYSCORE', txns, '(' .. ARGV[8], '+inf')
  redis.call('DEL', profile)
  last_seen = nil
end

local features = ''
if ARGV[1] == '1' then
  local kept = redis.call('GET', kept_key)
  if kept then
    local fingerprint
    fingerprint, features = string.match(kept, '^(%S+) (.*)$')
    if fingerprint ~= ARGV[7] then
      return 'CONFLICT'
    end
  else
    local count1h, sum1h, count24h, sum24h = 0, 0, 0, 0
    local from = string.format('(%.0f', ts - long_window)
    local rows = redis.call('ZRANGEBYSCORE', txns, from, ARGV[4], 'WITHSCORES')
    for i = 1, #rows, 2 do
      local amount = tonumber(string.match(rows[i], '|([^|]*)$'))
      count24h, sum24h = count24h + 1, sum24h + amount
      if tonumber(rows[i + 1]) > ts - tonumber(ARGV[9]) then
        count1h, sum1h = count1h + 1, sum1h + amount
      end
    end
    -- Redis evicts the two keys of an account one by one: a history without a profile still counts.
    features = string.format('%d %.17g %d %.17g %d %d %d', count1h, sum1h, count24h, sum24h,
      (last_seen and last[2] ~= ARGV[5]) and 1 or 0, (last_seen and last[3] ~= ARGV[6]) and 1 or 0,
      (last_seen or count24h > 0) and 0 or 1)
    redis.call('SET', kept_key, ARGV[7] .. ' ' .. features, 'EX', ARGV[12])
  end
end

if ts <= newest_accepted then
  local amount = ARGV[3]
  local known = redis.call('ZSCORE', txns, ARGV[2] .. '|' .. amount)
  while not known and string.find(amount, '%.') and string.find(amount, '[0.]$') do
    -- The version before wrote the amount as the client sent it: 42.5 for 42.50, 42.0 or 42 for 42.00.
    amount = string.sub(amount, 1, -2)
    known = redis.call('ZSCORE', txns, ARGV[2] .. '|' .. amount)
  end
  if not known then
    redis.call('ZADD', txns, ARGV[4], ARGV[2] .. '|' .. ARGV[3])
  end
  -- A known entry writes the profile too when that is gone or older, so a replay repairs it.
  if not last_seen or last_seen < ts or (last_seen == ts and not known) then
    redis.call('HSET', profile, 'lastDeviceId', ARGV[5], 'lastCountry', ARGV[6], 'lastSeen', ARGV[4])
    last_seen = ts
  end
  redis.call('ZREMRANGEBYSCORE', txns, '-inf', string.format('%.0f', last_seen - long_window))
  redis.call('EXPIRE', txns, ARGV[11])
  redis.call('EXPIRE', profile, ARGV[11])
end
return features
