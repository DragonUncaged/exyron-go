
local active_key = KEYS[1]
local hash_prefix = KEYS[2]
local recovered = {}

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)




local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

local function put_back(hash_key, id, priority_key, seq_key, attempts)
  local job = redis.call('HMGET', hash_key, 'priority', '_arrival', 'status')
  if not job[3] then return false end
  local arrival = job[2] or next_arrival(seq_key)
  if attempts and attempts ~= '0' then
    require_type(priority_key, 'zset')
    redis.call('HINCRBY', hash_key, 'attempt', attempts)
  end
  add_ordered(priority_key, job_priority(job[1]), arrival, id)
  redis.call('HSET', hash_key, 'status', 'pending', 'started_at', '', 'completion_token', '', '_arrival', arrival)
  return true
end


local stale = redis.call('ZRANGEBYSCORE', active_key, '-inf', now_ms - tonumber(ARGV[1]))
local processing_key = KEYS[4]
local count = redis.call('LLEN', processing_key)
for i = 1, count do
  local id = redis.call('LINDEX', processing_key, 0)
  local ok, returned = pcall(put_back, hash_prefix .. id, id, KEYS[3], KEYS[5])
  if not ok then
    redis.call('RPUSH', processing_key, id)
  elseif returned then
    table.insert(recovered, id)
  end
  redis.call('LPOP', processing_key)
end

for _, id in ipairs(stale) do
  local hash_key = hash_prefix .. id
  local ok, status = pcall(redis.call, 'HGET', hash_key, 'status')
  if ok and status == 'active' then
    local returned
    ok, returned = pcall(put_back, hash_key, id, KEYS[3], KEYS[5])
    if ok and returned then table.insert(recovered, id) end
  end
  if ok then redis.call('ZREM', active_key, id) end
end

return recovered
