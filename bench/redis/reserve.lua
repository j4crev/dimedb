-- ARGV: a random number for the seat, one for the buyer.
-- Keys are built here, which is fine on one server (not on a cluster).
local seat = 'seat:' .. (tonumber(ARGV[1]) % 500)
local count = 'buyer:' .. ARGV[2]
if redis.call('EXISTS', seat) == 1 then
    return 0
end
if tonumber(redis.call('GET', count) or '0') >= 4 then
    return -1
end
redis.call('SET', seat, ARGV[2], 'PX', 600000)
redis.call('INCR', count)
redis.call('PEXPIRE', count, 600000)
-- The request record.
redis.call('SET', 'req:' .. ARGV[2], seat)
return 1
