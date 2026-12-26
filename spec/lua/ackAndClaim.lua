

local function ack_queue(hash_key, token)
  local job = redis.call('HMGET', hash_key, 'completion_token', 'queue', 'status')
  if not job[2] or (job[1] or '') ~= token then return nil, 0 end
  if job[3] == 'active' then return job[2] end
  return nil, job[3] == 'completed' and token ~= '' and 2 or 0
end

local function acknowledge(hash_key, queue_prefix, job_id, completed_at, result_arg, ts, keep_lease)
  local channel = queue_prefix .. ':events'
  local result_json = result_arg ~= '' and result_arg or (redis.call('HGET', hash_key, 'result') or '')
  local event = cjson.encode({event='completed', jobId=job_id, result=result_json, ts=ts})
  if not keep_lease then
    local removed = redis.pcall('ZREM', queue_prefix .. ':active', job_id)
    if type(removed) == 'table' then return removed end
  end
  redis.call('XADD', channel .. ':stream', 'MAXLEN', '~', 500, '*', 'event', 'completed', 'jobId', job_id, 'result', result_json)
  if result_arg ~= '' then
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at, 'result', result_arg)
  else
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at)
  end
  redis.call('PUBLISH', channel, event)
  return 1
end


local function activation_data(data, started_at, token)
  local size = #data
  data[size + 1], data[size + 2] = 'status', 'active'
  data[size + 3], data[size + 4] = 'started_at', started_at
  data[size + 5], data[size + 6] = 'completion_token', token
  return cjson.encode(data)
end

local queue, refusal = ack_queue(KEYS[1], ARGV[1])
if not queue then return {refusal} end

local ready_key, active_key, hash_prefix, priority_key = KEYS[3], KEYS[4], KEYS[5], KEYS[6]
local id, member, data
if redis.call('SISMEMBER', KEYS[7], ARGV[5]) == 0 then
  local ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
  if not ordered[1] then
    while true do
      id = redis.call('RPOP', ready_key)
      if not id then break end
      data = redis.pcall('HGETALL', hash_prefix .. id)
      if data.err then
        redis.call('RPUSH', ready_key, id)
        return data
      end
      if #data > 0 then break end
    end
  else
    
local function hash_field(data, field)
  for i = 1, #data, 2 do
    if data[i] == field then return data[i + 1] end
  end
end

    
local function member_id(member)
  return string.sub(member, 21)
end

    while true do
      member = ordered[1]
      local score = tonumber(ordered[2])
      local tail
      if not member or score >= 0 then tail = redis.call('LINDEX', ready_key, -1) end
      if tail then
        local ready_data = redis.call('HGETALL', hash_prefix .. tail)
        local arrival = hash_field(ready_data, '_arrival')
        if score ~= 0 or not arrival or arrival < string.sub(member, 1, 19) then
          id, data, member = tail, ready_data, nil
          redis.call('RPOP', ready_key)
          if #data > 0 then break end
        end
      end
      if member then
        id = member_id(member)
        data = redis.call('HGETALL', hash_prefix .. id)
        if hash_field(data, 'id') then break end
        redis.call('ZREM', priority_key, member)
        ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
      elseif not tail then
        id = nil
        break
      end
    end
  end
end

local time = redis.call('TIME')
local queue_prefix = KEYS[2] .. queue
local same_claim = id and id == ARGV[3] and queue == ARGV[5]
if id then
  local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
  local lease = redis.pcall('ZADD', active_key, now_ms, id)
  if type(lease) == 'table' then
    if not member then redis.call('RPUSH', ready_key, id) end
    return lease
  end
end

local ok, result = pcall(acknowledge, KEYS[1], queue_prefix, ARGV[3], ARGV[2], ARGV[4] or '', time[1], same_claim)
if not ok or type(result) == 'table' then
  if id then
    if not same_claim then redis.call('ZREM', active_key, id) end
    if not member then redis.call('RPUSH', ready_key, id) end
  end
  if not ok then
    
if redis.call('HGET', KEYS[1], 'status') == 'active' then
  redis.call('ZADD', queue_prefix .. ':active', 'NX', tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000), ARGV[3])
end

    return redis.error_reply(result)
  end
  return result
end
if not id then return {1} end

local token = id .. ':' .. time[1] .. time[2]
redis.call('HSET', hash_prefix .. id, 'status', 'active', 'started_at', ARGV[2], 'completion_token', token)
if member then redis.call('ZREM', priority_key, member) end
return {1, id, token, activation_data(data, ARGV[2], token)}
