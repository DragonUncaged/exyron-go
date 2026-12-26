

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

local queue, refusal = ack_queue(KEYS[1], ARGV[1])
if not queue then return refusal end
local time = redis.call('TIME')
local queue_prefix = KEYS[2] .. queue
local ok, result = pcall(acknowledge, KEYS[1], queue_prefix, ARGV[3], ARGV[2], ARGV[4] or '', time[1])
if ok then return result end

if redis.call('HGET', KEYS[1], 'status') == 'active' then
  redis.call('ZADD', queue_prefix .. ':active', 'NX', tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000), ARGV[3])
end

return redis.error_reply(result)
