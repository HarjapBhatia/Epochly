-- A bucket holds up to `capacity` tokens and refills at `rate` tokens per second. Each call takes one.
-- Valkey runs a script as one step, so two servers can never take the same token.
-- Returns: 1 if a token was taken else 0, whole tokens left, milliseconds until the next token.
local capacity, rate = tonumber(ARGV[1]), tonumber(ARGV[2])
local t = redis.call('TIME') -- Valkey's clock, so all servers agree
local now = t[1] * 1000 + math.floor(t[2] / 1000)

local saved = redis.call('HMGET', KEYS[1], 'tokens', 'updated')
local tokens = tonumber(saved[1]) or capacity
local elapsed = math.max(0, now - (tonumber(saved[2]) or now))
tokens = math.min(capacity, tokens + elapsed / 1000 * rate)

local allowed, wait = 0, 0
if tokens >= 1 then
	allowed, tokens = 1, tokens - 1
else
	wait = math.ceil((1 - tokens) / rate * 1000)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'updated', string.format('%.0f', now))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 2000)) -- by then it would be full again anyway
return {allowed, math.floor(tokens), wait}
