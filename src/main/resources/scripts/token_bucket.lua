-- Token bucket rate limiter (implemented in Week 2).
-- KEYS[1] = bucket key
-- ARGV[1] = capacity (burst), ARGV[2] = refill rate per sec,
-- ARGV[3] = now in ms,        ARGV[4] = tokens requested
-- Returns { allowed (0/1), remaining tokens }

local capacity  = tonumber(ARGV[1])
local rate      = tonumber(ARGV[2])
local now       = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local data   = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  ts = now
end

local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + (elapsed / 1000.0) * rate)

local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) * 2)

return { allowed, math.floor(tokens) }
