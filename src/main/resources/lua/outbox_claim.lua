-- KEYS: 订单 Hash、到期索引。ARGV: 订单 ID、认领超时毫秒数。
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call('ZSCORE', KEYS[2], ARGV[1])
if not due or tonumber(due) > now then
    return {}
end

-- 先推迟下次认领，即使进程中断或数据库不可用，这条记录也会重新到期。
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[2]), ARGV[1])
local item = redis.call('HMGET', KEYS[1], 'userId', 'voucherId', 'status')
if not item[1] or not item[2] or (item[3] ~= 'PENDING' and item[3] ~= 'SENT') then
    return redis.error_reply('Invalid seckill outbox entry')
end
local attempt = redis.call('HINCRBY', KEYS[1], 'attempt', 1)
return {item[1], item[2], tostring(attempt)}
