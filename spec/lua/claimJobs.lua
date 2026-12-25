
if redis.call('SISMEMBER', KEYS[5], ARGV[3]) == 1 then return {} end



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

local function remove_ready(ready_key, priority_key, member, cursor)
  if member then
    redis.call('ZREM', priority_key, member)
    cursor.ordered = nil
  else
    redis.call('RPOP', ready_key)
    if cursor.ready then cursor.ready[#cursor.ready] = nil end
  end
end

local function peek_next(ready_key, priority_key, hash_prefix, cursor, limit)
  while true do
    if not cursor.ordered then cursor.ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES') end
    local member = cursor.ordered[1]
    local score = tonumber(cursor.ordered[2])
    local ready_id, data
    if not member and (cursor.ready or limit > 1) then
      if not cursor.ready or #cursor.ready == 0 then
        cursor.ready = redis.call('LRANGE', ready_key, -limit, -1)
      end
      ready_id = cursor.ready[#cursor.ready]
    elseif not member or score >= 0 then
      ready_id = redis.call('LINDEX', ready_key, -1)
    end
    if ready_id and score == 0 then
      data = redis.call('HGETALL', hash_prefix .. ready_id)
      local arrival = hash_field(data, '_arrival')
      if arrival and arrival >= string.sub(member, 1, 19) then ready_id, data = nil, nil end
    end
    local id = ready_id or (member and member_id(member))
    if not id then return nil end
    if ready_id then member = nil end

    data = data or redis.call('HGETALL', hash_prefix .. id)
    if hash_field(data, 'id') then return id, member, data end
    remove_ready(ready_key, priority_key, member, cursor)
  end
end

local function claim_ready(ready_key, priority_key, active_key, hash_prefix, started_at, id, member, data, cursor)
  local job = activate(active_key, hash_prefix .. id, id, started_at, id .. ':' .. time[1] .. time[2], data)
  remove_ready(ready_key, priority_key, member, cursor)
  return job
end

local results, cursor = {}, {}
local count = math.floor(tonumber(ARGV[1]))
for i = 1, count do
  local id, member, data = peek_next(KEYS[1], KEYS[4], KEYS[3], cursor, count - i + 1)
  if not id then break end
  local job = claim_ready(KEYS[1], KEYS[4], KEYS[2], KEYS[3], ARGV[2], id, member, data, cursor)
  for _, value in ipairs(job) do table.insert(results, value) end
end
return results
