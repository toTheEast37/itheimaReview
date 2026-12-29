-- 只有匹配的订单已经提交才清理。保留一人一单标记，不归还库存。
local item = redis.call('HMGET', KEYS[1], 'userId', 'voucherId')
if not item[1] and not item[2] then
    return 0
end
if item[1] ~= ARGV[2] or item[2] ~= ARGV[3] then
    return redis.error_reply('Seckill order and outbox entry do not match')
end
redis.call('ZREM', KEYS[2], ARGV[1])
return redis.call('DEL', KEYS[1])
