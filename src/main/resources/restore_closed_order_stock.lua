-- KEYS[1]: seckill stock hash
-- KEYS[2]: order compensation marker
-- ARGV[1]: marker TTL in seconds

local marked = redis.call('set', KEYS[2], '1', 'NX', 'EX', ARGV[1])
if not marked then
    return 0
end

if redis.call('exists', KEYS[1]) == 1 then
    redis.call('hincrby', KEYS[1], 'stock', 1)
end

return 1
