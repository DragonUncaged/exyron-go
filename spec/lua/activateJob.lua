
local job_id = ARGV[3]
local processing_key = KEYS[4]
local priority_key = KEYS[5]
local hash_key = KEYS[2] .. job_id
if not redis.call('LPOS', processing_key, job_id) then return nil end

local arrival = redis.call('HGET', hash_key, '_arrival')
if not arrival and redis.call('EXISTS', hash_key) == 0 then
  redis.call('LREM', processing_key, 1, job_id)
  return nil
end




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

local function remove_previous_ready(ready_key, priority_key, id, previous)
  if previous[1] and previous[2] == 'pending' and not previous[3] then
    local removed = redis.call('ZREM', priority_key, ordered_member(previous[1], id))
    if removed == 0 then redis.call('LREM', ready_key, 0, id) end
  end
end

local function leave_scheduled(hash_key, scheduled_key, member)
  if member then
    redis.call('ZREM', scheduled_key, member)
    redis.call('HDEL', hash_key, '_scheduled_member')
  end
end

local function arrive(hash_key, seq_key, ready_key, priority_key, priority, id, scheduled_key)
  local previous = redis.call('HMGET', hash_key, '_arrival', 'status', '_scheduled_member')
  local arrival = next_arrival(seq_key)
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  if scheduled_key then leave_scheduled(hash_key, scheduled_key, previous[3]) end
  remove_previous_ready(ready_key, priority_key, id, previous)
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



local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)


local function hash_field(data, field)
  for i = 1, #data, 2 do
    if data[i] == field then return data[i + 1] end
  end
end


local function activation_data(data, started_at, token)
  local size = #data
  data[size + 1], data[size + 2] = 'status', 'active'
  data[size + 3], data[size + 4] = 'started_at', started_at
  data[size + 5], data[size + 6] = 'completion_token', token
  return cjson.encode(data)
end

local function activate(active_key, hash_key, id, started_at, token, data)
  if #data == 0 then return nil end

  local result = activation_data(data, started_at, token)
  redis.call('ZADD', active_key, now_ms, id)
  redis.call('HSET', hash_key, 'status', 'active', 'started_at', started_at, 'completion_token', token)
  return {id, token, result}
end


local function member_id(member)
  return string.sub(member, 21)
end

if redis.call('SISMEMBER', KEYS[3], ARGV[4]) == 1 then
  put_back(hash_key, job_id, priority_key, KEYS[6])
  redis.call('LREM', processing_key, 1, job_id)
  return nil
end

while true do
  local ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
  local member = ordered[1]
  if not member then break end
  local score = tonumber(ordered[2])
  if score > 0 or (score == 0 and (not arrival or member >= ordered_member(arrival, job_id))) then break end

  local first_id = member_id(member)
  local first_hash = KEYS[2] .. first_id
  local data = redis.call('HGETALL', first_hash)
  if hash_field(data, 'id') then
    require_type(KEYS[1], 'zset')
    put_back(hash_key, job_id, priority_key, KEYS[6])
    redis.call('LREM', processing_key, 1, job_id)
    local job = activate(KEYS[1], first_hash, first_id, ARGV[2], first_id .. ':' .. time[1] .. time[2], data)
    redis.call('ZREM', priority_key, member)
    return job
  end
  redis.call('ZREM', priority_key, member)
end

local job = activate(KEYS[1], hash_key, job_id, ARGV[2], ARGV[1], redis.call('HGETALL', hash_key))
redis.call('LREM', processing_key, 1, job_id)
return job
