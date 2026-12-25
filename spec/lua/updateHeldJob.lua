
local held = redis.call('HMGET', KEYS[1], 'status', 'completion_token')
if held[1] == 'active' and held[2] == ARGV[1] then
  redis.call('HSET', KEYS[1], unpack(ARGV, 2))
end
