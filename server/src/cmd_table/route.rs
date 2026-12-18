//! Generated O(1) dispatch route of every wire command.
//!
//! The tables come from a compile-time verified CHD perfect hash: one FNV-1a
//! probe selects a displacement row, the second picks the slot, and the slot
//! names one entry of [`super::ROUTE_LI`]. Every name lands in its own slot,
//! so a lookup costs two array reads plus one confirming compare and never
//! walks a list. `tool` regenerated nothing at runtime; the const assertion in
//! [`super`] re-checks injectivity on every build.
//!
//! Table layout: `ROUTE_SEED_LI` holds the per-bucket displacement, `ROUTE_SLOT_LI`
//! maps a probe slot to the entry index (or `NO_SLOT`), and `ROUTE_NAME_LI` /
//! `ROUTE_TEXT_LI` carry the uppercase wire name and its lowercase display form.
//! The probe itself lives in [`super`] so the const verifier and the runtime
//! lookup share one implementation.

/// Slot count of the perfect-hash table. A power of two, so the probe masks.
pub(super) const ROUTE_SLOT_CNT: usize = 1024;
/// Slot mask matching [`ROUTE_SLOT_CNT`].
pub(super) const ROUTE_SLOT_MASK: usize = ROUTE_SLOT_CNT - 1;
/// Bucket count of the displacement table.
pub(super) const ROUTE_BUCKET_CNT: usize = 248;
/// Slot marker for an entry-free slot.
pub(super) const NO_SLOT: i16 = -1;
/// Per-bucket displacement added to the slot probe.
#[rustfmt::skip]
pub(super) const ROUTE_SEED_LI: [u16; ROUTE_BUCKET_CNT] = [
  1, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  2, 0, 1, 0, 0, 0, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
  0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 0, 1, 0, 3, 1, 0,
  0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
  0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1,
  0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0,
  0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  0, 1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0,
  0, 0, 0, 0, 2, 0, 0, 1, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 0,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  0, 0, 0, 1, 0, 0, 0, 0,
];

/// Entry index behind every probe slot, or [`NO_SLOT`].
#[rustfmt::skip]
pub(super) const ROUTE_SLOT_LI: [i16; ROUTE_SLOT_CNT] = [
  -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 147, -1, -1, -1, -1, 235, 64,
  -1, -1, 127, -1, -1, -1, -1, 85, 19, -1, -1, -1, 14, -1, -1, -1, -1, -1, -1, -1,
  -1, -1, 181, -1, 266, -1, -1, 5, 20, -1, -1, -1, 180, -1, -1, -1, -1, -1, 155, 11,
  -1, -1, -1, -1, 60, 188, -1, -1, -1, -1, -1, 247, -1, -1, -1, -1, -1, -1, -1, 149,
  -1, -1, 268, -1, -1, 156, -1, 16, -1, -1, -1, -1, -1, 136, -1, 76, -1, -1, -1, 164,
  216, -1, -1, -1, -1, -1, -1, -1, 265, -1, -1, -1, -1, -1, 121, -1, 218, -1, 245, 241,
  -1, 199, -1, -1, -1, -1, -1, -1, -1, 74, -1, -1, -1, -1, -1, 159, 182, -1, -1, 63,
  -1, 7, -1, -1, -1, -1, 184, -1, -1, -1, 175, 229, 171, -1, -1, 10, -1, 196, -1, 250,
  -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 28, -1, -1, -1,
  -1, -1, -1, -1, -1, 138, -1, -1, -1, -1, -1, -1, -1, -1, -1, 209, -1, -1, 205, -1,
  -1, -1, -1, 115, -1, 0, -1, -1, -1, -1, -1, -1, 145, 228, 84, -1, -1, -1, -1, 62,
  -1, 163, 18, -1, -1, -1, 113, 24, -1, 213, 248, -1, 185, -1, -1, -1, -1, -1, -1, 230,
  172, -1, -1, -1, -1, -1, 177, -1, 123, -1, -1, 1, 54, 227, -1, -1, 263, -1, -1, -1,
  -1, -1, -1, -1, -1, -1, -1, -1, 91, -1, 29, 269, -1, -1, -1, 257, -1, -1, 148, 194,
  -1, -1, 92, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 23, 111, -1, -1, -1, -1,
  -1, -1, 3, -1, -1, -1, 244, -1, -1, -1, 80, -1, -1, 67, 256, 191, 37, -1, -1, -1,
  -1, -1, -1, -1, 153, 252, -1, -1, -1, -1, 43, 167, -1, -1, 6, -1, -1, -1, -1, -1,
  -1, -1, -1, -1, -1, 107, -1, 143, -1, -1, 223, -1, 61, -1, -1, -1, 134, 93, 45, 238,
  -1, -1, -1, 215, -1, 225, 187, 105, -1, -1, -1, -1, -1, 168, -1, -1, 2, -1, -1, -1,
  -1, -1, 95, -1, -1, -1, -1, -1, 99, 237, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
  -1, -1, -1, 251, 124, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
  -1, -1, 198, 26, -1, -1, -1, -1, -1, -1, -1, -1, 51, 130, -1, -1, -1, -1, -1, -1,
  239, -1, -1, -1, 75, 253, -1, -1, -1, -1, -1, -1, 141, -1, -1, -1, -1, -1, -1, -1,
  -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 58, -1, 170, -1,
  -1, -1, 202, 96, 117, -1, -1, -1, 72, -1, -1, -1, -1, 242, -1, -1, -1, -1, -1, -1,
  -1, -1, 236, -1, -1, -1, -1, -1, -1, -1, -1, -1, 220, -1, -1, 21, -1, -1, 97, -1,
  -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 106, 53, -1, -1, -1, -1, -1, 34, 189,
  -1, 39, 27, 128, 38, 22, -1, -1, -1, -1, 83, -1, -1, -1, -1, -1, -1, -1, -1, -1,
  -1, -1, 254, -1, -1, 135, -1, 32, 208, -1, -1, -1, 81, 144, -1, -1, 258, 142, 131, 90,
  52, 88, 50, 178, 186, -1, -1, 166, -1, 57, -1, -1, -1, -1, -1, -1, -1, -1, 169, -1,
  -1, -1, -1, -1, 232, -1, -1, -1, -1, 219, 17, -1, -1, -1, -1, -1, -1, -1, 222, -1,
  -1, -1, -1, 173, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
  -1, 101, -1, -1, -1, -1, -1, -1, 30, -1, -1, -1, -1, 249, -1, -1, -1, 152, -1, 200,
  89, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 129, -1, -1, -1,
  -1, -1, -1, -1, 157, 179, 110, -1, -1, 162, 87, -1, -1, -1, -1, -1, 25, -1, -1, -1,
  -1, 56, -1, -1, -1, -1, -1, -1, 206, -1, 211, -1, -1, -1, -1, -1, -1, 133, 33, -1,
  -1, 261, -1, 4, -1, -1, 82, 212, -1, -1, -1, -1, -1, -1, 231, -1, -1, -1, -1, -1,
  -1, -1, -1, -1, -1, -1, -1, 255, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
  -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 183, 9, 267, -1, -1, -1, -1, -1, 79,
  -1, -1, 98, -1, -1, -1, 151, 78, -1, -1, 233, 46, -1, -1, -1, -1, -1, -1, -1, 71,
  -1, -1, 246, 210, -1, 264, 35, 109, 48, 55, -1, 160, 44, -1, -1, -1, -1, -1, -1, 240,
  -1, 161, 103, 15, -1, 259, 42, -1, 49, -1, -1, -1, 192, 158, 73, 207, 125, 112, -1, 201,
  -1, 86, -1, 150, -1, 77, 139, 114, -1, -1, -1, -1, -1, -1, 68, 195, 137, -1, -1, 47,
  -1, -1, -1, -1, 190, 221, 243, -1, -1, -1, 193, -1, -1, 116, -1, 13, -1, -1, 132, -1,
  -1, 118, -1, -1, -1, 262, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 36, -1, -1, -1,
  -1, -1, -1, 100, -1, -1, 66, 214, -1, -1, -1, 70, -1, -1, 59, -1, -1, 119, -1, -1,
  -1, 102, 165, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 31, 65, -1, 203, -1, 8, -1,
  140, -1, 176, -1, 12, 174, 224, 69, 226, 234, -1, -1, 40, 104, 217, -1, -1, -1, -1, -1,
  -1, -1, 126, -1, 271, -1, -1, -1, 122, 260, -1, -1, 146, -1, -1, -1, -1, -1, -1, -1,
  -1, 108, 41, -1, -1, 94, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 154, -1, -1, -1,
  -1, -1, -1, -1, 270, -1, -1, -1, -1, -1, -1, -1, 204, -1, -1, 197, 120, -1, -1, -1,
  -1, -1, -1, -1,
];

/// Wire name of every route entry, uppercase.
#[rustfmt::skip]
pub(super) const ROUTE_NAME_LI: &[&[u8]] = &[
  b"APPEND", b"BITCOUNT", b"BITFIELD", b"BITFIELD_RO", b"BITOP", b"BITPOS",
  b"BLMOVE", b"BLMPOP", b"BLPOP", b"BRPOP", b"BZMPOP", b"BZPOPMAX",
  b"BZPOPMIN", b"CONFIG", b"COPY", b"DBSIZE", b"DECR", b"DECRBY",
  b"DEL", b"DELEX", b"DELIFEQ", b"DUMP", b"EXISTS", b"EXPIRE",
  b"EXPIREAT", b"FLUSHALL", b"FLUSHDB", b"FT.AGGREGATE", b"FT.ALIASADD", b"FT.ALIASDEL",
  b"FT.ALIASUPDATE", b"FT.ALTER", b"FT.CREATE", b"FT.CURSOR", b"FT.DROPINDEX", b"FT.EXPLAIN",
  b"FT.EXPLAINCLI", b"FT.INFO", b"FT.SEARCH", b"FT.TAGVALS", b"FT._LIST", b"GEOADD",
  b"GEODIST", b"GEOHASH", b"GEOPOS", b"GEOSEARCH", b"GEOSEARCHSTORE", b"GET",
  b"GETBIT", b"GETDEL", b"GETEX", b"GETRANGE", b"HDEL", b"HEXISTS",
  b"HEXPIRE", b"HEXPIREAT", b"HEXPIRETIME", b"HGET", b"HGETALL", b"HGETDEL",
  b"HGETEX", b"HINCRBY", b"HINCRBYFLOAT", b"HKEYS", b"HLEN", b"HMGET",
  b"HMSET", b"HPERSIST", b"HPEXPIRE", b"HPEXPIREAT", b"HPEXPIRETIME", b"HPTTL",
  b"HRANDFIELD", b"HSCAN", b"HSET", b"HSETEX", b"HSETNX", b"HTTL",
  b"HVALS", b"INCR", b"INCRBY", b"INCRBYFLOAT", b"INCREX", b"JSON.ARRAPPEND",
  b"JSON.ARRINDEX", b"JSON.ARRINSERT", b"JSON.ARRLEN", b"JSON.ARRPOP", b"JSON.ARRTRIM", b"JSON.CLEAR",
  b"JSON.DEBUG", b"JSON.DEL", b"JSON.FORGET", b"JSON.GET", b"JSON.MERGE", b"JSON.MGET",
  b"JSON.MSET", b"JSON.NUMINCRBY", b"JSON.NUMMULTBY", b"JSON.OBJKEYS", b"JSON.OBJLEN", b"JSON.RESP",
  b"JSON.SET", b"JSON.STRAPPEND", b"JSON.STRLEN", b"JSON.TOGGLE", b"JSON.TYPE", b"KEYS",
  b"LINDEX", b"LINSERT", b"LLEN", b"LMOVE", b"LMPOP", b"LPOP",
  b"LPOS", b"LPUSH", b"LPUSHX", b"LRANGE", b"LREM", b"LSET",
  b"LTRIM", b"MEMORY", b"MGET", b"MOVE", b"MSET", b"MSETEX",
  b"MSETNX", b"OBJECT", b"PERSIST", b"PEXPIRE", b"PEXPIREAT", b"PFADD",
  b"PFCOUNT", b"PFMERGE", b"PSETEX", b"PTTL", b"RANDOMKEY", b"RENAME",
  b"RENAMENX", b"RESTORE", b"RPOP", b"RPOPLPUSH", b"RPUSH", b"RPUSHX",
  b"SADD", b"SCAN", b"SCARD", b"SDIFF", b"SDIFFSTORE", b"SET",
  b"SETBIT", b"SETEX", b"SETNX", b"SETRANGE", b"SINTER", b"SINTERCARD",
  b"SINTERSTORE", b"SISMEMBER", b"SMEMBERS", b"SMISMEMBER", b"SMOVE", b"SORT",
  b"SORT_RO", b"SPOP", b"SRANDMEMBER", b"SREM", b"SSCAN", b"STRLEN",
  b"SUBSTR", b"SUNION", b"SUNIONSTORE", b"SWAPDB", b"TIME", b"TTL",
  b"TYPE", b"UNLINK", b"XACK", b"XADD", b"XAUTOCLAIM", b"XCLAIM",
  b"XDEL", b"XGROUP", b"XINFO", b"XLEN", b"XPENDING", b"XRANGE",
  b"XREAD", b"XREADGROUP", b"XREVRANGE", b"XTRIM", b"ZADD", b"ZCARD",
  b"ZCOUNT", b"ZDIFF", b"ZDIFFSTORE", b"ZINCRBY", b"ZINTER", b"ZINTERCARD",
  b"ZINTERSTORE", b"ZLEXCOUNT", b"ZMPOP", b"ZMSCORE", b"ZPOPMAX", b"ZPOPMIN",
  b"ZRANDMEMBER", b"ZRANGE", b"ZRANGEBYLEX", b"ZRANGEBYSCORE", b"ZRANGESTORE", b"ZRANK",
  b"ZREM", b"ZREMRANGEBYLEX", b"ZREMRANGEBYRANK", b"ZREMRANGEBYSCORE", b"ZREVRANGE", b"ZREVRANGEBYLEX",
  b"ZREVRANGEBYSCORE", b"ZREVRANK", b"ZSCAN", b"ZSCORE", b"ZUNION", b"ZUNIONSTORE",
  b"QUIT", b"MULTI", b"EXEC", b"DISCARD", b"WATCH", b"UNWATCH",
  b"RESET", b"SLOWLOG", b"MONITOR", b"REPLCONF", b"PSYNC", b"SYNC",
  b"WAIT", b"WAITAOF", b"REPLICAOF", b"SLAVEOF", b"ROLE", b"ECHO",
  b"AUTH", b"HELLO", b"PING", b"SELECT", b"CLIENT", b"COMMAND",
  b"INFO", b"ACL", b"PUBLISH", b"SPUBLISH", b"SUBSCRIBE", b"UNSUBSCRIBE",
  b"PSUBSCRIBE", b"PUNSUBSCRIBE", b"SSUBSCRIBE", b"SUNSUBSCRIBE", b"PUBSUB", b"READONLY",
  b"READWRITE", b"CLUSTER", b"GETSET", b"HSTRLEN", b"LCS", b"EXPIRETIME",
  b"PEXPIRETIME", b"TOUCH", b"BRPOPLPUSH", b"GEORADIUS", b"GEORADIUS_RO", b"GEORADIUSBYMEMBER",
  b"GEORADIUSBYMEMBER_RO", b"XSETID",
];

/// Lowercase display text of every route entry, reused by `CLIENT INFO`.
#[rustfmt::skip]
pub(super) const ROUTE_TEXT_LI: &[&str] = &[
  "append", "bitcount", "bitfield", "bitfield_ro", "bitop", "bitpos", "blmove", "blmpop",
  "blpop", "brpop", "bzmpop", "bzpopmax", "bzpopmin", "config", "copy", "dbsize",
  "decr", "decrby", "del", "delex", "delifeq", "dump", "exists", "expire",
  "expireat", "flushall", "flushdb", "ft.aggregate", "ft.aliasadd", "ft.aliasdel", "ft.aliasupdate", "ft.alter",
  "ft.create", "ft.cursor", "ft.dropindex", "ft.explain", "ft.explaincli", "ft.info", "ft.search", "ft.tagvals",
  "ft._list", "geoadd", "geodist", "geohash", "geopos", "geosearch", "geosearchstore", "get",
  "getbit", "getdel", "getex", "getrange", "hdel", "hexists", "hexpire", "hexpireat",
  "hexpiretime", "hget", "hgetall", "hgetdel", "hgetex", "hincrby", "hincrbyfloat", "hkeys",
  "hlen", "hmget", "hmset", "hpersist", "hpexpire", "hpexpireat", "hpexpiretime", "hpttl",
  "hrandfield", "hscan", "hset", "hsetex", "hsetnx", "httl", "hvals", "incr",
  "incrby", "incrbyfloat", "increx", "json.arrappend", "json.arrindex", "json.arrinsert", "json.arrlen", "json.arrpop",
  "json.arrtrim", "json.clear", "json.debug", "json.del", "json.forget", "json.get", "json.merge", "json.mget",
  "json.mset", "json.numincrby", "json.nummultby", "json.objkeys", "json.objlen", "json.resp", "json.set", "json.strappend",
  "json.strlen", "json.toggle", "json.type", "keys", "lindex", "linsert", "llen", "lmove",
  "lmpop", "lpop", "lpos", "lpush", "lpushx", "lrange", "lrem", "lset",
  "ltrim", "memory", "mget", "move", "mset", "msetex", "msetnx", "object",
  "persist", "pexpire", "pexpireat", "pfadd", "pfcount", "pfmerge", "psetex", "pttl",
  "randomkey", "rename", "renamenx", "restore", "rpop", "rpoplpush", "rpush", "rpushx",
  "sadd", "scan", "scard", "sdiff", "sdiffstore", "set", "setbit", "setex",
  "setnx", "setrange", "sinter", "sintercard", "sinterstore", "sismember", "smembers", "smismember",
  "smove", "sort", "sort_ro", "spop", "srandmember", "srem", "sscan", "strlen",
  "substr", "sunion", "sunionstore", "swapdb", "time", "ttl", "type", "unlink",
  "xack", "xadd", "xautoclaim", "xclaim", "xdel", "xgroup", "xinfo", "xlen",
  "xpending", "xrange", "xread", "xreadgroup", "xrevrange", "xtrim", "zadd", "zcard",
  "zcount", "zdiff", "zdiffstore", "zincrby", "zinter", "zintercard", "zinterstore", "zlexcount",
  "zmpop", "zmscore", "zpopmax", "zpopmin", "zrandmember", "zrange", "zrangebylex", "zrangebyscore",
  "zrangestore", "zrank", "zrem", "zremrangebylex", "zremrangebyrank", "zremrangebyscore", "zrevrange", "zrevrangebylex",
  "zrevrangebyscore", "zrevrank", "zscan", "zscore", "zunion", "zunionstore", "quit", "multi",
  "exec", "discard", "watch", "unwatch", "reset", "slowlog", "monitor", "replconf",
  "psync", "sync", "wait", "waitaof", "replicaof", "slaveof", "role", "echo",
  "auth", "hello", "ping", "select", "client", "command", "info", "acl",
  "publish", "spublish", "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe", "sunsubscribe",
  "pubsub", "readonly", "readwrite", "cluster", "getset", "hstrlen", "lcs", "expiretime",
  "pexpiretime", "touch", "brpoplpush", "georadius", "georadius_ro", "georadiusbymember", "georadiusbymember_ro", "xsetid",
];
