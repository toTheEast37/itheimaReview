-- 消费者可能先于 ACK 完成清理，旧一轮 ACK 也可能在补发之后才到达。
if redis.call('HGET', KEYS[1], 'attempt') ~= ARGV[2] then
    return 0
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('HSET', KEYS[1], 'status', 'SENT')
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[3]), ARGV[1])
return 1
