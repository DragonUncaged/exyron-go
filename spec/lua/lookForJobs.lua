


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


local function member_id(member)
  return string.sub(member, 21)
end

local function promote_due(scheduled_key, hash_prefix, prefix, limit)
  local members = redis.call('ZRANGEBYSCORE', scheduled_key, '-inf', now_ms, 'LIMIT', 0, limit)
  local ids = {}
  for _, member in ipairs(members) do
    local id = member_id(member)
    local hash_key = hash_prefix .. id
    local job = redis.call('HMGET', hash_key, 'queue', 'priority', '_scheduled_member')
    if job[1] and job[3] == member then
      local queue_prefix = prefix .. job[1]
      local ready_key, priority_key = queue_prefix .. ':ready', queue_prefix .. ':priority'
      local arrival = next_arrival(queue_prefix .. ':seq')
      require_type(ready_key, 'list')
      require_type(priority_key, 'zset')
      arrive(hash_key, ready_key, priority_key, job_priority(job[2]), id, arrival)
      redis.call('HSET', hash_key, 'status', 'pending')
      redis.call('HDEL', hash_key, '_scheduled_member')
      table.insert(ids, id)
    end
    redis.call('ZREM', scheduled_key, member)
  end
  return ids, #members
end

local moved, _, removed = pcall(promote_due, KEYS[1], KEYS[2], KEYS[3], ARGV[1])
local found = {redis.call('SISMEMBER', KEYS[4], ARGV[2]), moved and removed or 0}
local indexes = {}
for i = 3, #ARGV do
  table.insert(indexes, KEYS[3] .. ARGV[i] .. ':ready')
  table.insert(indexes, KEYS[3] .. ARGV[i] .. ':priority')
end
for first = 1, #indexes, 1000 do
  local last = math.min(first + 999, #indexes)
  if redis.call('EXISTS', unpack(indexes, first, last)) > 0 then
    for i = first, last, 2 do
      if redis.call('EXISTS', indexes[i], indexes[i + 1]) > 0 then
        table.insert(found, ARGV[(i + 5) / 2])
      end
    end
  end
end
return found
