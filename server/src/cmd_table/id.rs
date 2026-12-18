//! Compile-time command identification table for the data families.
//!
//! Each supported data command is listed once in [`CMD_TABLE`], which carries
//! its wire name and [`CmdId`]. The identifier maps to the owning
//! [`CmdFamily`], so the dispatcher enters one family executor, and the route
//! builder resolves the same table at compile time while it materializes the
//! perfect hash. Names are normalized to uppercase, so recognition is ASCII
//! case-insensitive and allocation free.

use core::cmp::Ordering;

/// Owning module of one data command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmdFamily {
  Db,
  Server,
  String,
  Key,
  Hash,
  Set,
  ZSet,
  Bitmap,
  GeoHll,
  List,
  Sort,
  Stream,
  Json,
  Search,
}

// Keep the wire name, discriminant and executor together. A separate
// positional family array can silently reroute every following command.
macro_rules! commands {
  ($( $name:literal => $id:ident, $family:ident; )+) => {
    /// Identifier of one supported data command.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    #[repr(u16)]
    pub enum CmdId { $( $id, )+ }

    impl CmdId {
      /// Family executor that owns this command.
      #[must_use]
      pub(crate) const fn family(self) -> CmdFamily {
        match self { $( Self::$id => CmdFamily::$family, )+ }
      }
    }

    /// Supported data commands, sorted by ASCII uppercase name.
    pub const CMD_TABLE: &[(&[u8], CmdId)] = &[$( ($name, CmdId::$id), )+];
  };
}

commands! {
  b"APPEND" => Append, String;
  b"BITCOUNT" => Bitcount, Bitmap;
  b"BITFIELD" => Bitfield, Bitmap;
  b"BITFIELD_RO" => BitfieldRo, Bitmap;
  b"BITOP" => Bitop, Bitmap;
  b"BITPOS" => Bitpos, Bitmap;
  b"BLMOVE" => Blmove, List;
  b"BLMPOP" => Blmpop, List;
  b"BLPOP" => Blpop, List;
  b"BRPOP" => Brpop, List;
  b"BRPOPLPUSH" => Brpoplpush, Key;
  b"BZMPOP" => Bzmpop, List;
  b"BZPOPMAX" => Bzpopmax, List;
  b"BZPOPMIN" => Bzpopmin, List;
  b"CONFIG" => Config, Server;
  b"COPY" => Copy, Key;
  b"DBSIZE" => Dbsize, Server;
  b"DECR" => Decr, String;
  b"DECRBY" => Decrby, String;
  b"DEL" => Del, Key;
  b"DELEX" => Delex, String;
  b"DELIFEQ" => Delifeq, String;
  b"DUMP" => Dump, Key;
  b"EXISTS" => Exists, Key;
  b"EXPIRE" => Expire, Key;
  b"EXPIREAT" => Expireat, Key;
  b"EXPIRETIME" => Expiretime, Key;
  b"FLUSHALL" => Flushall, Db;
  b"FLUSHDB" => Flushdb, Db;
  b"FT.AGGREGATE" => FtAggregate, Search;
  b"FT.ALIASADD" => FtAliasadd, Search;
  b"FT.ALIASDEL" => FtAliasdel, Search;
  b"FT.ALIASUPDATE" => FtAliasupdate, Search;
  b"FT.ALTER" => FtAlter, Search;
  b"FT.CREATE" => FtCreate, Search;
  b"FT.CURSOR" => FtCursor, Search;
  b"FT.DROPINDEX" => FtDropindex, Search;
  b"FT.EXPLAIN" => FtExplain, Search;
  b"FT.EXPLAINCLI" => FtExplaincli, Search;
  b"FT.INFO" => FtInfo, Search;
  b"FT.SEARCH" => FtSearch, Search;
  b"FT.TAGVALS" => FtTagvals, Search;
  b"FT._LIST" => FtList, Search;
  b"GEOADD" => Geoadd, GeoHll;
  b"GEODIST" => Geodist, GeoHll;
  b"GEOHASH" => Geohash, GeoHll;
  b"GEOPOS" => Geopos, GeoHll;
  b"GEORADIUS" => Georadius, GeoHll;
  b"GEORADIUSBYMEMBER" => Georadiusbymember, GeoHll;
  b"GEORADIUSBYMEMBER_RO" => GeoradiusbymemberRo, GeoHll;
  b"GEORADIUS_RO" => GeoradiusRo, GeoHll;
  b"GEOSEARCH" => Geosearch, GeoHll;
  b"GEOSEARCHSTORE" => Geosearchstore, GeoHll;
  b"GET" => Get, String;
  b"GETBIT" => Getbit, Bitmap;
  b"GETDEL" => Getdel, String;
  b"GETEX" => Getex, String;
  b"GETRANGE" => Getrange, String;
  b"GETSET" => Getset, String;
  b"HDEL" => Hdel, Hash;
  b"HEXISTS" => Hexists, Hash;
  b"HEXPIRE" => Hexpire, Hash;
  b"HEXPIREAT" => Hexpireat, Hash;
  b"HEXPIRETIME" => Hexpiretime, Hash;
  b"HGET" => Hget, Hash;
  b"HGETALL" => Hgetall, Hash;
  b"HGETDEL" => Hgetdel, Hash;
  b"HGETEX" => Hgetex, Hash;
  b"HINCRBY" => Hincrby, Hash;
  b"HINCRBYFLOAT" => Hincrbyfloat, Hash;
  b"HKEYS" => Hkeys, Hash;
  b"HLEN" => Hlen, Hash;
  b"HMGET" => Hmget, Hash;
  b"HMSET" => Hmset, Hash;
  b"HPERSIST" => Hpersist, Hash;
  b"HPEXPIRE" => Hpexpire, Hash;
  b"HPEXPIREAT" => Hpexpireat, Hash;
  b"HPEXPIRETIME" => Hpexpiretime, Hash;
  b"HPTTL" => Hpttl, Hash;
  b"HRANDFIELD" => Hrandfield, Hash;
  b"HSCAN" => Hscan, Hash;
  b"HSET" => Hset, Hash;
  b"HSETEX" => Hsetex, Hash;
  b"HSETNX" => Hsetnx, Hash;
  b"HSTRLEN" => Hstrlen, Hash;
  b"HTTL" => Httl, Hash;
  b"HVALS" => Hvals, Hash;
  b"INCR" => Incr, String;
  b"INCRBY" => Incrby, String;
  b"INCRBYFLOAT" => Incrbyfloat, String;
  b"INCREX" => Increx, String;
  b"JSON.ARRAPPEND" => JsonArrappend, Json;
  b"JSON.ARRINDEX" => JsonArrindex, Json;
  b"JSON.ARRINSERT" => JsonArrinsert, Json;
  b"JSON.ARRLEN" => JsonArrlen, Json;
  b"JSON.ARRPOP" => JsonArrpop, Json;
  b"JSON.ARRTRIM" => JsonArrtrim, Json;
  b"JSON.CLEAR" => JsonClear, Json;
  b"JSON.DEBUG" => JsonDebug, Json;
  b"JSON.DEL" => JsonDel, Json;
  b"JSON.FORGET" => JsonForget, Json;
  b"JSON.GET" => JsonGet, Json;
  b"JSON.MERGE" => JsonMerge, Json;
  b"JSON.MGET" => JsonMget, Json;
  b"JSON.MSET" => JsonMset, Json;
  b"JSON.NUMINCRBY" => JsonNumincrby, Json;
  b"JSON.NUMMULTBY" => JsonNummultby, Json;
  b"JSON.OBJKEYS" => JsonObjkeys, Json;
  b"JSON.OBJLEN" => JsonObjlen, Json;
  b"JSON.RESP" => JsonResp, Json;
  b"JSON.SET" => JsonSet, Json;
  b"JSON.STRAPPEND" => JsonStrappend, Json;
  b"JSON.STRLEN" => JsonStrlen, Json;
  b"JSON.TOGGLE" => JsonToggle, Json;
  b"JSON.TYPE" => JsonType, Json;
  b"KEYS" => Keys, Key;
  b"LCS" => Lcs, String;
  b"LINDEX" => Lindex, List;
  b"LINSERT" => Linsert, List;
  b"LLEN" => Llen, List;
  b"LMOVE" => Lmove, List;
  b"LMPOP" => Lmpop, List;
  b"LPOP" => Lpop, List;
  b"LPOS" => Lpos, List;
  b"LPUSH" => Lpush, List;
  b"LPUSHX" => Lpushx, List;
  b"LRANGE" => Lrange, List;
  b"LREM" => Lrem, List;
  b"LSET" => Lset, List;
  b"LTRIM" => Ltrim, List;
  b"MEMORY" => Memory, Key;
  b"MGET" => Mget, String;
  b"MOVE" => Move, Key;
  b"MSET" => Mset, String;
  b"MSETEX" => Msetex, String;
  b"MSETNX" => Msetnx, String;
  b"OBJECT" => Object, Key;
  b"PERSIST" => Persist, Key;
  b"PEXPIRE" => Pexpire, Key;
  b"PEXPIREAT" => Pexpireat, Key;
  b"PEXPIRETIME" => Pexpiretime, Key;
  b"PFADD" => Pfadd, GeoHll;
  b"PFCOUNT" => Pfcount, GeoHll;
  b"PFMERGE" => Pfmerge, GeoHll;
  b"PSETEX" => Psetex, String;
  b"PTTL" => Pttl, Key;
  b"RANDOMKEY" => Randomkey, Key;
  b"RENAME" => Rename, Key;
  b"RENAMENX" => Renamenx, Key;
  b"RESTORE" => Restore, Key;
  b"RPOP" => Rpop, List;
  b"RPOPLPUSH" => Rpoplpush, List;
  b"RPUSH" => Rpush, List;
  b"RPUSHX" => Rpushx, List;
  b"SADD" => Sadd, Set;
  b"SCAN" => Scan, Key;
  b"SCARD" => Scard, Set;
  b"SDIFF" => Sdiff, Set;
  b"SDIFFSTORE" => Sdiffstore, Set;
  b"SET" => Set, String;
  b"SETBIT" => Setbit, Bitmap;
  b"SETEX" => Setex, String;
  b"SETNX" => Setnx, String;
  b"SETRANGE" => Setrange, String;
  b"SINTER" => Sinter, Set;
  b"SINTERCARD" => Sintercard, Set;
  b"SINTERSTORE" => Sinterstore, Set;
  b"SISMEMBER" => Sismember, Set;
  b"SMEMBERS" => Smembers, Set;
  b"SMISMEMBER" => Smismember, Set;
  b"SMOVE" => Smove, Set;
  b"SORT" => Sort, Sort;
  b"SORT_RO" => SortRo, Sort;
  b"SPOP" => Spop, Set;
  b"SRANDMEMBER" => Srandmember, Set;
  b"SREM" => Srem, Set;
  b"SSCAN" => Sscan, Set;
  b"STRLEN" => Strlen, String;
  b"SUBSTR" => Substr, String;
  b"SUNION" => Sunion, Set;
  b"SUNIONSTORE" => Sunionstore, Set;
  b"SWAPDB" => Swapdb, Db;
  b"TIME" => Time, Server;
  b"TOUCH" => Touch, Key;
  b"TTL" => Ttl, Key;
  b"TYPE" => Type, Key;
  b"UNLINK" => Unlink, Key;
  b"XACK" => Xack, Stream;
  b"XADD" => Xadd, Stream;
  b"XAUTOCLAIM" => Xautoclaim, Stream;
  b"XCLAIM" => Xclaim, Stream;
  b"XDEL" => Xdel, Stream;
  b"XGROUP" => Xgroup, Stream;
  b"XINFO" => Xinfo, Stream;
  b"XLEN" => Xlen, Stream;
  b"XPENDING" => Xpending, Stream;
  b"XRANGE" => Xrange, Stream;
  b"XREAD" => Xread, Stream;
  b"XREADGROUP" => Xreadgroup, Stream;
  b"XREVRANGE" => Xrevrange, Stream;
  b"XSETID" => Xsetid, Stream;
  b"XTRIM" => Xtrim, Stream;
  b"ZADD" => Zadd, ZSet;
  b"ZCARD" => Zcard, ZSet;
  b"ZCOUNT" => Zcount, ZSet;
  b"ZDIFF" => Zdiff, ZSet;
  b"ZDIFFSTORE" => Zdiffstore, ZSet;
  b"ZINCRBY" => Zincrby, ZSet;
  b"ZINTER" => Zinter, ZSet;
  b"ZINTERCARD" => Zintercard, ZSet;
  b"ZINTERSTORE" => Zinterstore, ZSet;
  b"ZLEXCOUNT" => Zlexcount, ZSet;
  b"ZMPOP" => Zmpop, ZSet;
  b"ZMSCORE" => Zmscore, ZSet;
  b"ZPOPMAX" => Zpopmax, ZSet;
  b"ZPOPMIN" => Zpopmin, ZSet;
  b"ZRANDMEMBER" => Zrandmember, ZSet;
  b"ZRANGE" => Zrange, ZSet;
  b"ZRANGEBYLEX" => Zrangebylex, ZSet;
  b"ZRANGEBYSCORE" => Zrangebyscore, ZSet;
  b"ZRANGESTORE" => Zrangestore, ZSet;
  b"ZRANK" => Zrank, ZSet;
  b"ZREM" => Zrem, ZSet;
  b"ZREMRANGEBYLEX" => Zremrangebylex, ZSet;
  b"ZREMRANGEBYRANK" => Zremrangebyrank, ZSet;
  b"ZREMRANGEBYSCORE" => Zremrangebyscore, ZSet;
  b"ZREVRANGE" => Zrevrange, ZSet;
  b"ZREVRANGEBYLEX" => Zrevrangebylex, ZSet;
  b"ZREVRANGEBYSCORE" => Zrevrangebyscore, ZSet;
  b"ZREVRANK" => Zrevrank, ZSet;
  b"ZSCAN" => Zscan, ZSet;
  b"ZSCORE" => Zscore, ZSet;
  b"ZUNION" => Zunion, ZSet;
  b"ZUNIONSTORE" => Zunionstore, ZSet;
}

// The compile-time binary search requires strict ordering and unique names.
const _: () = {
  let mut idx = 1;
  while idx < CMD_TABLE.len() {
    assert!(matches!(
      cmp_table_stored(CMD_TABLE[idx - 1].0, CMD_TABLE[idx].0),
      Ordering::Less
    ));
    idx += 1;
  }
};

impl CmdId {
  /// Resolves one uppercase-normalized name to its identifier in const context.
  ///
  /// The search folds only the query byte, because every table name is already
  /// uppercase; the route builder calls this while it materializes the perfect
  /// hash.
  pub(crate) const fn const_lookup(name: &[u8]) -> Option<CmdId> {
    let mut lo = 0_usize;
    let mut hi = CMD_TABLE.len();
    while lo < hi {
      let mid = (lo + hi) / 2;
      match cmp_table_stored(CMD_TABLE[mid].0, name) {
        Ordering::Equal => return Some(CMD_TABLE[mid].1),
        Ordering::Less => lo = mid + 1,
        Ordering::Greater => hi = mid,
      }
    }
    None
  }
}

/// Three-way order of one stored uppercase table name against one query name.
///
/// Only the query byte folds; integer comparisons stay const-callable, so the
/// route builder can run the search at compile time.
const fn cmp_table_stored(stored: &[u8], query: &[u8]) -> Ordering {
  use core::cmp::Ordering;
  let mut idx = 0_usize;
  while idx < query.len() {
    if idx >= stored.len() {
      return Ordering::Less;
    }
    let probe = query[idx].to_ascii_uppercase();
    if stored[idx] < probe {
      return Ordering::Less;
    }
    if stored[idx] > probe {
      return Ordering::Greater;
    }
    idx += 1;
  }
  if stored.len() < query.len() {
    Ordering::Less
  } else if stored.len() > query.len() {
    Ordering::Greater
  } else {
    Ordering::Equal
  }
}
