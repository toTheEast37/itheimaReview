-- KEYS: 券 Hash、用户抢购标记。ARGV: 字符串订单号、活动截止秒。
-- 关单后消息可能延迟到活动结束，也可能在用户重新抢购后重放。
local now = tonumber(redis.call('TIME')[1])
if now >= tonumber(ARGV[2]) or redis.call('GET', KEYS[2]) ~= ARGV[1] then
    return 0
end

-- 缺失的库存不能直接从 0 开始加。HINCRBY 失败时也必须保留原标记。
if redis.call('HEXISTS', KEYS[1], 'stock') == 0 then
    return redis.error_reply('Missing seckill stock')
end
redis.call('HINCRBY', KEYS[1], 'stock', 1)
redis.call('DEL', KEYS[2])
return 1
