
local lost = {}

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

for i = 1, #ARGV, 2 do
  local held = redis.call('HMGET', KEYS[2] .. ARGV[i], 'status', 'completion_token')
  if held[1] == 'active' and held[2] == ARGV[i + 1] then
    redis.call('ZADD', KEYS[1], now_ms, ARGV[i])
  else
    table.insert(lost, ARGV[i])
  end
end
return lost
