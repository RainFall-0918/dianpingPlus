-- KEYS[1]: seckill stock hash
-- KEYS[2]: users who have ordered this voucher
-- KEYS[3]: pending order hash
-- KEYS[4]: pending order index
-- ARGV[1]: voucher id
-- ARGV[2]: user id
-- ARGV[3]: order id

local stockKey = KEYS[1]
local orderKey = KEYS[2]
local pendingKey = KEYS[3]
local pendingIndexKey = KEYS[4]

local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]

local stock = tonumber(redis.call('hget', stockKey, 'stock'))
local beginTime = tonumber(redis.call('hget', stockKey, 'beginTime'))
local endTime = tonumber(redis.call('hget', stockKey, 'endTime'))
if not stock or not beginTime or not endTime then
    return 3
end

local currentTime = tonumber(redis.call('time')[1])
if currentTime < beginTime then
    return 4
end
if currentTime > endTime then
    return 5
end
if stock <= 0 then
    return 1
end
if redis.call('sismember', orderKey, userId) == 1 then
    return 2
end

redis.call('hincrby', stockKey, 'stock', -1)
redis.call('sadd', orderKey, userId)
redis.call('hset', pendingKey,
        'userId', userId,
        'voucherId', voucherId,
        'orderId', orderId)
redis.call('zadd', pendingIndexKey, currentTime, orderId)

local expireAt = endTime + 86400
redis.call('expireat', stockKey, expireAt)
redis.call('expireat', orderKey, expireAt)

return 0
