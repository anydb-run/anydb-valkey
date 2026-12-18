#!/usr/bin/env -S bun
// Generates the compile-time Valkey command catalogue from the upstream
// `commands/*.json` files. The output is deterministic, so running the script
// twice produces byte-identical modules.

import { existsSync } from 'node:fs'
import { readdir, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import read from '@1-/read'
import write from '@3-/write'

const ACL_CATEGORY_LI = [
    'ADMIN',
    'BITMAP',
    'BLOCKING',
    'CONNECTION',
    'DANGEROUS',
    'FAST',
    'GEO',
    'HASH',
    'HYPERLOGLOG',
    'KEYSPACE',
    'LIST',
    'PATHHASH',
    'PUBSUB',
    'READ',
    'SCRIPTING',
    'SET',
    'SLOW',
    'SORTEDSET',
    'STREAM',
    'STRING',
    'TRANSACTION',
    'WRITE'
  ],
  CMD_FLAG_LI = [
    'ALLOW_BUSY',
    'ALL_DBS',
    'ADMIN',
    'ASKING',
    'BLOCKING',
    'DENYOOM',
    'FAST',
    'LOADING',
    'MAY_REPLICATE',
    'MOVABLE_KEYS',
    'NO_ASYNC_LOADING',
    'NO_AUTH',
    'NO_MANDATORY_KEYS',
    'NO_MULTI',
    'NOSCRIPT',
    'ONLY_SENTINEL',
    'PROTECTED',
    'PUBSUB',
    'READONLY',
    'SENTINEL',
    'SKIP_MONITOR',
    'STALE',
    'TOUCHES_ARBITRARY_KEYS',
    'WRITE'
  ],
  KEY_SPEC_FLAG_LI = [
    'ACCESS',
    'DELETE',
    'INCOMPLETE',
    'INSERT',
    'NOT_KEY',
    'OW',
    'RM',
    'RO',
    'RW',
    'UPDATE',
    'VARIABLE_FLAGS'
  ],
  CHANNEL_FLAG_LI = ['PATTERN', 'PUBLISH', 'SUBSCRIBE', 'UNSUBSCRIBE'],
  TIP_LI = [
    'NONDETERMINISTIC_OUTPUT',
    'NONDETERMINISTIC_OUTPUT_ORDER',
    'REQUEST_POLICY:ALL_NODES',
    'REQUEST_POLICY:ALL_SHARDS',
    'REQUEST_POLICY:MULTI_SHARD',
    'REQUEST_POLICY:SPECIAL',
    'RESPONSE_POLICY:AGG_LOGICAL_AND',
    'RESPONSE_POLICY:AGG_MIN',
    'RESPONSE_POLICY:AGG_SUM',
    'RESPONSE_POLICY:ALL_SUCCEEDED',
    'RESPONSE_POLICY:ONE_SUCCEEDED',
    'RESPONSE_POLICY:SPECIAL'
  ],
  DB_ID_POSITION = 0,
  DB_ID_KEYWORD = 1,
  MAX_FILE_LINE = 800,
  // Channel rules are absent from the JSON catalogue: `CHANNEL_SPEC_MAP`
  // mirrors the `CMD_CHANNEL_*` entries registered in
  // ref/protocol/valkey/src/db.c.
  CHANNEL_SPEC_MAP = new Map([
    ['SUBSCRIBE', ['SUBSCRIBE', 1, -1]],
    ['SSUBSCRIBE', ['SUBSCRIBE', 1, -1]],
    ['UNSUBSCRIBE', ['UNSUBSCRIBE', 1, -1]],
    ['SUNSUBSCRIBE', ['UNSUBSCRIBE', 1, -1]],
    ['PSUBSCRIBE', ['PATTERN|SUBSCRIBE', 1, -1]],
    ['PUNSUBSCRIBE', ['PATTERN|UNSUBSCRIBE', 1, -1]],
    ['PUBLISH', ['PUBLISH', 1, 1]],
    ['SPUBLISH', ['PUBLISH', 1, 1]]
  ]),
  // Module command metadata declared by the JSON and search modules whose
  // upstream command JSON does not live in the core `commands/` directory.
  // Names use the same normalized form as generated core entries, and each
  // descriptor carries the complete CommandSpec fields the generator emits.
  SINGLE_KEY_SPEC = (flags) => [
    {
      flags,
      begin_search: { index: { pos: 1 } },
      find_keys: { range: { lastkey: 0, step: 1, limit: 0 } }
    }
  ],
  DEBUG_KEY_SPEC = [
    {
      flags: ['ACCESS', 'RO'],
      begin_search: { index: { pos: 2 } },
      find_keys: { range: { lastkey: 0, step: 1, limit: 0 } }
    }
  ],
  MGET_KEY_SPEC = [
    {
      flags: ['ACCESS', 'RO'],
      begin_search: { index: { pos: 1 } },
      find_keys: { range: { lastkey: -2, step: 1, limit: 0 } }
    }
  ],
  MSET_KEY_SPEC = [
    {
      flags: ['OW', 'UPDATE'],
      begin_search: { index: { pos: 1 } },
      find_keys: { range: { lastkey: -1, step: 3, limit: 0 } }
    }
  ],
  READ_WRITE_KEY_SPEC = () => SINGLE_KEY_SPEC(['ACCESS', 'RW', 'UPDATE']),
  DELETE_KEY_SPEC = () => SINGLE_KEY_SPEC(['DELETE']),
  OVERWRITE_KEY_SPEC = () => SINGLE_KEY_SPEC(['OW', 'UPDATE']),
  READ_KEY_SPEC = () => SINGLE_KEY_SPEC(['ACCESS', 'RO']),
  moduleCommand = (arity, acl_categories, command_flags, key_specs = []) => ({
    arity,
    acl_categories,
    command_flags,
    key_specs
  }),
  MODULE_COMMAND_LI = [
    ['FT.AGGREGATE', moduleCommand(-3, ['READ', 'SLOW'], ['READONLY'])],
    [
      'FT.ALIASADD',
      moduleCommand(
        3,
        ['ADMIN', 'DANGEROUS', 'FAST', 'WRITE'],
        ['FAST', 'WRITE']
      )
    ],
    [
      'FT.ALIASDEL',
      moduleCommand(
        2,
        ['ADMIN', 'DANGEROUS', 'FAST', 'WRITE'],
        ['FAST', 'WRITE']
      )
    ],
    [
      'FT.ALIASUPDATE',
      moduleCommand(
        3,
        ['ADMIN', 'DANGEROUS', 'FAST', 'WRITE'],
        ['FAST', 'WRITE']
      )
    ],
    [
      'FT.ALTER',
      moduleCommand(-6, ['ADMIN', 'DANGEROUS', 'SLOW', 'WRITE'], ['WRITE'])
    ],
    [
      'FT.CREATE',
      moduleCommand(
        -5,
        ['ADMIN', 'DANGEROUS', 'FAST', 'WRITE'],
        ['FAST', 'WRITE']
      )
    ],
    ['FT.CURSOR', moduleCommand(-4, ['READ', 'SLOW'], ['READONLY'])],
    ['FT.CURSOR|DEL', moduleCommand(4, ['WRITE'], ['WRITE'])],
    ['FT.CURSOR|READ', moduleCommand(-4, ['READ', 'SLOW'], ['READONLY'])],
    [
      'FT.DROPINDEX',
      moduleCommand(
        -2,
        ['ADMIN', 'DANGEROUS', 'FAST', 'WRITE'],
        ['FAST', 'WRITE']
      )
    ],
    ['FT.EXPLAIN', moduleCommand(3, ['FAST', 'READ'], ['FAST', 'READONLY'])],
    ['FT.EXPLAINCLI', moduleCommand(3, ['FAST', 'READ'], ['FAST', 'READONLY'])],
    ['FT.INFO', moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'])],
    ['FT.SEARCH', moduleCommand(-3, ['READ', 'SLOW'], ['READONLY'])],
    ['FT.TAGVALS', moduleCommand(3, ['READ', 'SLOW'], ['READONLY'])],
    ['FT._LIST', moduleCommand(1, ['ADMIN', 'READ', 'SLOW'], ['READONLY'])],
    [
      'JSON.ARRAPPEND',
      moduleCommand(
        -4,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.ARRINDEX',
      moduleCommand(-4, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ],
    [
      'JSON.ARRINSERT',
      moduleCommand(
        -5,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.ARRLEN',
      moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ],
    [
      'JSON.ARRPOP',
      moduleCommand(
        -2,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.ARRTRIM',
      moduleCommand(
        5,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.CLEAR',
      moduleCommand(
        -2,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.DEBUG',
      moduleCommand(-3, ['SLOW', 'READ'], ['READONLY'], DEBUG_KEY_SPEC)
    ],
    [
      'JSON.DEL',
      moduleCommand(-2, ['FAST', 'WRITE'], ['FAST', 'WRITE'], DELETE_KEY_SPEC())
    ],
    [
      'JSON.FORGET',
      moduleCommand(-2, ['FAST', 'WRITE'], ['FAST', 'WRITE'], DELETE_KEY_SPEC())
    ],
    [
      'JSON.GET',
      moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ],
    [
      'JSON.MERGE',
      moduleCommand(4, ['WRITE'], ['WRITE'], READ_WRITE_KEY_SPEC())
    ],
    [
      'JSON.MGET',
      moduleCommand(-3, ['FAST', 'READ'], ['FAST', 'READONLY'], MGET_KEY_SPEC)
    ],
    ['JSON.MSET', moduleCommand(-4, ['WRITE'], ['WRITE'], MSET_KEY_SPEC)],
    [
      'JSON.NUMINCRBY',
      moduleCommand(
        4,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.NUMMULTBY',
      moduleCommand(
        4,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.OBJKEYS',
      moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ],
    [
      'JSON.OBJLEN',
      moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ],
    [
      'JSON.RESP',
      moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ],
    ['JSON.SET', moduleCommand(-4, ['WRITE'], ['WRITE'], OVERWRITE_KEY_SPEC())],
    [
      'JSON.STRAPPEND',
      moduleCommand(
        -3,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.STRLEN',
      moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ],
    [
      'JSON.TOGGLE',
      moduleCommand(
        -2,
        ['FAST', 'WRITE'],
        ['FAST', 'WRITE'],
        READ_WRITE_KEY_SPEC()
      )
    ],
    [
      'JSON.TYPE',
      moduleCommand(-2, ['FAST', 'READ'], ['FAST', 'READONLY'], READ_KEY_SPEC())
    ]
  ],
  // Database rules come from the upstream `get_dbid_args` field, keyed by the
  // C helper it names.
  DB_ID_RULE_MAP = new Map([
    ['selectDbIdArgs', [DB_ID_POSITION, [1]]],
    ['swapdbDbIdArgs', [DB_ID_POSITION, [1, 2]]],
    ['moveDbIdArgs', [DB_ID_POSITION, [2]]],
    ['copyDbIdArgs', [DB_ID_KEYWORD, 'DB', 3]]
  ]),
  PROTO_DIR = join(import.meta.dirname, '..'),
  // `VALKEY_SOURCE` points at an upstream checkout supplied by the upgrade
  // driver; the repository reference is the deterministic fallback.
  VALKEY_SOURCE =
    process.env.VALKEY_SOURCE ??
    process.env.UPSTREAM_SOURCE ??
    join(PROTO_DIR, '../../../../ref/protocol/valkey'),
  COMMAND_DIR = join(VALKEY_SOURCE, 'src/commands'),
  OUT_DIR = join(PROTO_DIR, 'src/command_table/data'),
  fail = (msg) => {
    throw new Error(msg)
  },
  byteStr = (text) => {
    if (!/^[\x20-\x7e]*$/.test(text)) fail('non-ASCII command text: ' + text)
    return 'b"' + text.replaceAll('\\', '\\\\').replaceAll('"', '\\"') + '"'
  },
  uniqueSorted = (item_li) => [...new Set(item_li)].sort(),
  // `BitOr` is not usable in a const initializer, so the generator emits the
  // const `union` chain instead.
  flagExpr = (type, flag_li) =>
    flag_li.length === 0
      ? type + '::EMPTY'
      : flag_li
          .map((flag) => type + '::' + flag)
          .reduce((left, right) => left + '.union(' + right + ')'),
  flagLiCheck = (kind, flag_li, known_li) => {
    for (const flag of flag_li) {
      if (!known_li.includes(flag)) fail(kind + ': unknown flag ' + flag)
    }
  },
  tipLiCheck = (tip_li) => {
    for (const tip of tip_li) {
      if (!TIP_LI.includes(tip)) fail('command_tips: unknown tip ' + tip)
    }
  },
  // Mirrors `populateCommandLegacyRangeSpec` in
  // ref/protocol/valkey/src/server.c: the legacy range covers every key only
  // for one plain index/range spec without INCOMPLETE, or for a chain of
  // consecutive plain range specs.
  movableKey = (key_raw) => {
    const key_spec_li = key_raw ?? [],
      beginIndexOf = (spec) => spec.begin_search?.index,
      findRangeOf = (spec) => spec.find_keys?.range,
      incompleteOf = (spec) => (spec.flags ?? []).includes('INCOMPLETE')
    if (key_spec_li.length === 0) return false
    if (
      key_spec_li.length === 1 &&
      beginIndexOf(key_spec_li[0]) &&
      findRangeOf(key_spec_li[0])
    ) {
      return incompleteOf(key_spec_li[0])
    }
    let first_pos = Infinity,
      prev_last = 0,
      movable = false
    for (const spec of key_spec_li) {
      const index = beginIndexOf(spec),
        range = findRangeOf(spec)
      if (
        !index ||
        !range ||
        range.step !== 1 ||
        (prev_last !== 0 && prev_last !== index.pos - 1)
      ) {
        movable = true
        continue
      }
      if (incompleteOf(spec)) movable = true
      first_pos = Math.min(first_pos, index.pos)
      prev_last = range.lastkey >= 0 ? index.pos + range.lastkey : range.lastkey
    }
    return movable || first_pos === Infinity
  },
  beginSearchExpr = (begin) => {
    if (begin.index)
      return 'KeyBeginSearch::Index { pos: ' + begin.index.pos + ' }'
    if (begin.keyword) {
      return (
        'KeyBeginSearch::Keyword { keyword: ' +
        byteStr(begin.keyword.keyword) +
        ', start_from: ' +
        begin.keyword.startfrom +
        ' }'
      )
    }
    if ('unknown' in begin) return 'KeyBeginSearch::Unknown'
    fail('unknown begin_search: ' + JSON.stringify(begin))
  },
  keyFindExpr = (find) => {
    if (find.range) {
      return (
        'KeyFind::Range { last_key: ' +
        find.range.lastkey +
        ', step: ' +
        find.range.step +
        ', limit: ' +
        find.range.limit +
        ' }'
      )
    }
    if (find.keynum) {
      return (
        'KeyFind::KeyNum { key_num_idx: ' +
        find.keynum.keynumidx +
        ', first_key: ' +
        find.keynum.firstkey +
        ', step: ' +
        find.keynum.step +
        ' }'
      )
    }
    if ('unknown' in find) return 'KeyFind::Unknown'
    fail('unknown key_find: ' + JSON.stringify(find))
  },
  keySpecExpr = (key_spec_li = []) =>
    '&[' +
    key_spec_li
      .map((key_spec) => {
        const flag_li = uniqueSorted(key_spec.flags ?? [])
        flagLiCheck('key_specs.flags', flag_li, KEY_SPEC_FLAG_LI)
        return (
          'KeySpec { flag: ' +
          flagExpr('KeySpecFlags', flag_li) +
          ', begin_search: ' +
          beginSearchExpr(key_spec.begin_search) +
          ', key_find: ' +
          keyFindExpr(key_spec.find_keys) +
          ' }'
        )
      })
      .join(', ') +
    ']',
  channelSpecExpr = (name) => {
    const spec = CHANNEL_SPEC_MAP.get(name)
    if (!spec) return '&[]'
    const [flag_li, start, count] = spec,
      channel_flag_li = uniqueSorted(flag_li.split('|'))
    flagLiCheck('channel_specs.flags', channel_flag_li, CHANNEL_FLAG_LI)
    return (
      '&[ChannelSpec { flag: ' +
      flagExpr('ChannelFlags', channel_flag_li) +
      ', start: ' +
      start +
      ', count: ' +
      count +
      ' }]'
    )
  },
  dbIdExpr = (name, dbid) => {
    if (dbid === undefined) return 'DbIdArgs::None'
    const rule = DB_ID_RULE_MAP.get(dbid)
    if (!rule) fail('unknown get_dbid_args for ' + name + ': ' + dbid)
    const [kind, value, from] = rule
    return kind === DB_ID_POSITION
      ? 'DbIdArgs::Position(&[' + value.join(', ') + '])'
      : 'DbIdArgs::Keyword { keyword: ' +
          byteStr(value) +
          ', from: ' +
          from +
          ' }'
  },
  tipExpr = (tip_raw) => {
    const tip_li = uniqueSorted(tip_raw ?? [])
    tipLiCheck(tip_li)
    return '&[' + tip_li.map(byteStr).join(', ') + ']'
  },
  commandSpecText = (name, desc) => {
    const acl_flag_li = uniqueSorted(desc.acl_categories ?? []),
      cmd_flag_li = uniqueSorted([
        ...(desc.command_flags ?? []),
        ...(movableKey(desc.key_specs) ? ['MOVABLE_KEYS'] : [])
      ])
    flagLiCheck('acl_categories', acl_flag_li, ACL_CATEGORY_LI)
    flagLiCheck('command_flags', cmd_flag_li, CMD_FLAG_LI)
    return [
      '  CommandSpec {',
      '    name: ' + byteStr(name) + ',',
      '    arity: ' + desc.arity + ',',
      '    command_flag: ' +
        flagExpr(
          'CmdFlags',
          cmd_flag_li.map((flag) => 'CMD_' + flag)
        ) +
        ',',
      '    acl_cat: ' + flagExpr('AclCatFlags', acl_flag_li) + ',',
      '    key_spec_li: ' + keySpecExpr(desc.key_specs) + ',',
      '    channel_spec_li: ' + channelSpecExpr(name) + ',',
      '    db_id_arg: ' + dbIdExpr(name, desc.get_dbid_args) + ',',
      '    tip_li: ' + tipExpr(desc.command_tips) + ',',
      '  },'
    ].join('\n')
  },
  chunkText = (letter, spec_li) =>
    [
      '//! Generated command metadata for normalized names starting with `' +
        letter.toUpperCase() +
        '`.',
      '//!',
      '//! Generated by `tool/command_table_gen.js`; do not edit by hand.',
      '',
      'use crate::command_table::*;',
      '',
      '#[rustfmt::skip]',
      'pub(super) const SPEC: &[CommandSpec] = &[',
      spec_li.map(([name, desc]) => commandSpecText(name, desc)).join('\n'),
      '];',
      ''
    ].join('\n'),
  modText = (letter_li, chunk_map) => {
    const mod_li = letter_li.map((letter) => 'mod ' + letter + ';'),
      item_li = []
    for (const letter of letter_li) {
      const len = chunk_map.get(letter).length
      for (let idx = 0; idx < len; ++idx) {
        item_li.push('  ' + letter + '::SPEC[' + idx + '],')
      }
    }
    return [
      '//! Generated index of the static Valkey command table.',
      '//!',
      '//! Generated by `tool/command_table_gen.js`; do not edit by hand.',
      '',
      'use crate::command_table::CommandSpec;',
      '',
      ...mod_li,
      '',
      '#[rustfmt::skip]',
      'pub static COMMAND_SPEC_TABLE: &[CommandSpec] = &[',
      item_li.join('\n'),
      '];',
      ''
    ].join('\n')
  },
  lineCheck = (file, text) => {
    const line_cnt = (text.match(/\n/g) ?? []).length
    if (line_cnt > MAX_FILE_LINE) {
      fail(file + ' has ' + line_cnt + ' lines, over ' + MAX_FILE_LINE)
    }
  },
  commandLoad = async () => {
    const file_li = (await readdir(COMMAND_DIR))
        .filter((file) => file.endsWith('.json'))
        .sort(),
      spec_li = []
    for (const file of file_li) {
      const cmd_map = JSON.parse(await read(join(COMMAND_DIR, file)))
      for (const [name, desc] of Object.entries(cmd_map)) {
        const full_name = desc.container
          ? desc.container.toUpperCase() + '|' + name.toUpperCase()
          : name.toUpperCase()
        spec_li.push([full_name, desc])
      }
    }
    for (const [name, desc] of MODULE_COMMAND_LI) {
      if (spec_li.some(([known]) => known === name)) {
        fail('duplicate module command: ' + name)
      }
      spec_li.push([name, desc])
    }
    spec_li.sort((left, right) =>
      left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0
    )
    return spec_li
  },
  specCheck = (spec_li) => {
    if (spec_li.length === 0) fail('no commands found in ' + COMMAND_DIR)
    for (let idx = 0; idx < spec_li.length; ++idx) {
      const [name, desc] = spec_li[idx]
      if (!/^[A-Z][A-Z0-9_|.-]*$/.test(name)) fail('bad command name: ' + name)
      if (!Number.isInteger(desc.arity)) fail('bad arity for ' + name)
      if (idx > 0 && spec_li[idx - 1][0] === name)
        fail('duplicate command: ' + name)
      if (
        desc.get_dbid_args !== undefined &&
        !DB_ID_RULE_MAP.has(desc.get_dbid_args)
      ) {
        fail('unknown get_dbid_args for ' + name + ': ' + desc.get_dbid_args)
      }
    }
    for (const name of CHANNEL_SPEC_MAP.keys()) {
      if (!spec_li.some(([known]) => known === name)) {
        fail('metadata names a missing command: ' + name)
      }
    }
  },
  chunkGroup = (spec_li) => {
    const group = new Map()
    for (const spec of spec_li) {
      const letter = spec[0][0].toLowerCase(),
        item_li = group.get(letter) ?? []
      item_li.push(spec)
      group.set(letter, item_li)
    }
    return group
  },
  staleRemove = async (keep_li) => {
    if (!existsSync(OUT_DIR)) return
    for (const file of await readdir(OUT_DIR)) {
      if (file.endsWith('.rs') && !keep_li.includes(file)) {
        await unlink(join(OUT_DIR, file))
      }
    }
  },
  main = async () => {
    const spec_li = await commandLoad()
    specCheck(spec_li)
    const chunk_map = chunkGroup(spec_li),
      letter_li = [...chunk_map.keys()].sort(),
      text_map = new Map()
    for (const letter of letter_li) {
      const file = letter + '.rs',
        text = chunkText(letter, chunk_map.get(letter))
      lineCheck(file, text)
      text_map.set(file, text)
    }
    const mod_text = modText(letter_li, chunk_map)
    lineCheck('mod.rs', mod_text)
    text_map.set('mod.rs', mod_text)
    await staleRemove([...text_map.keys()])
    for (const [file, text] of text_map) {
      write(join(OUT_DIR, file), text)
    }
    console.log(
      'generated ' +
        spec_li.length +
        ' commands in ' +
        letter_li.length +
        ' chunks'
    )
  }

export { COMMAND_DIR, commandLoad, specCheck }

if (import.meta.main) await main()
