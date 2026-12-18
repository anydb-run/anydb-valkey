#!lua name=site_db

-- Document database Lua used by the base0 compatibility smoke test. Rows keep
-- the original layout: id (8 bytes, big endian), version (4 bytes) and name.
-- Secondary indexes are NUL-separated `name\0id` members in sorted sets.

local spack = struct.pack

local ROW_HASH = 'site:row'
local ROW_IDX = 'site:idx'
local ROW_SEQ = 'site:seq:doc'
local UID_HASH = 'site:uid:row'
local UID_SEQ = 'site:seq:uid'

local function reg_ro(name, fn)
  redis.register_function{ function_name = name, callback = fn, flags = { 'no-writes' } }
end

local function reg_rw(name, fn)
  redis.register_function(name, fn)
end

reg_rw('site_insert', function(key_li, arg_li)
  local ver = arg_li[1]
  local name = arg_li[2]
  local id = spack('>I8', redis.call('INCR', ROW_SEQ))
  redis.call('HSET', ROW_HASH, id, id .. ver .. name)
  redis.call('ZADD', ROW_IDX, 0, name .. '\0' .. id)
  return id
end)

reg_ro('site_get', function(key_li, arg_li)
  local row = redis.call('HGET', ROW_HASH, arg_li[1])
  if not row then
    return {}
  end
  return { row }
end)

reg_rw('site_rename', function(key_li, arg_li)
  local id = arg_li[1]
  local row = redis.call('HGET', ROW_HASH, id)
  if not row then
    return 0
  end
  local ver = string.sub(row, 9, 12)
  local old_name = string.sub(row, 13)
  redis.call('ZREM', ROW_IDX, old_name .. '\0' .. id)
  redis.call('ZADD', ROW_IDX, 0, arg_li[2] .. '\0' .. id)
  redis.call('HSET', ROW_HASH, id, id .. ver .. arg_li[2])
  return 1
end)

reg_ro('site_li', function(key_li, arg_li)
  return redis.call('ZRANGE', ROW_IDX, 0, -1)
end)

reg_rw('site_rm', function(key_li, arg_li)
  local id = arg_li[1]
  local row = redis.call('HGET', ROW_HASH, id)
  if not row then
    return 0
  end
  redis.call('ZREM', ROW_IDX, string.sub(row, 13) .. '\0' .. id)
  return redis.call('HDEL', ROW_HASH, id)
end)

reg_rw('uid_add', function(key_li, arg_li)
  local id = spack('>I8', redis.call('INCR', UID_SEQ))
  redis.call('HSET', UID_HASH, id, arg_li[1])
  return id
end)

reg_ro('uid_get', function(key_li, arg_li)
  local name = redis.call('HGET', UID_HASH, arg_li[1])
  if not name then
    return {}
  end
  return { name }
end)
