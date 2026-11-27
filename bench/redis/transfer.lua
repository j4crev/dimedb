-- Fixed benchmark command: move one unit from KEYS[1] to KEYS[2].
-- KEYS[3] is this command's receipt. A replay returns the same success.
if redis.call('EXISTS', KEYS[3]) == 1 then return 1 end
local source = tonumber(redis.call('GET', KEYS[1]))
local destination = tonumber(redis.call('GET', KEYS[2]))
if KEYS[1] == KEYS[2] or not source or not destination or source < 1 then return 0 end
-- Both benchmark balances stay below 2^53. Validate before writing; publish
-- both balances and the receipt together, even if a command would error.
redis.call('MSET', KEYS[1], source - 1, KEYS[2], destination + 1, KEYS[3], '1')
return 1
