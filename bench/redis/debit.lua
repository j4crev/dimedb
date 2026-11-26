-- KEYS: balance, request ID. ARGV: amount.
local seen = redis.call('GET', KEYS[2])
if seen then
    return tonumber(seen)
end
local amount = tonumber(ARGV[1])
if tonumber(redis.call('GET', KEYS[1])) < amount then
    return -1
end
local left = redis.call('DECRBY', KEYS[1], amount)
redis.call('SET', KEYS[2], left)
return left
