use core::str::from_utf8;

use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  AclCatFlags, CmdArg, CmdArgLi, CmdFlags, CommandSpec, command_spec, command_spec_sub,
};
use hio::r#trait::RemoteWake;

use super::TrackingCfg;
use crate::{key_meta::key_index_li, server::ValkeyServer};

/// Resolves the command catalogue row of one invocation.
pub(crate) fn invocation_spec<'a>(
  name: &[u8],
  list: &'a CmdArgLi<'a>,
) -> Option<&'static CommandSpec> {
  if let Some(sub) = list.rest().first()
    && let Some(spec) = command_spec_sub(name, sub.as_bytes())
  {
    return Some(spec);
  }
  command_spec(name)
}

/// Extracts every key argument of one invocation through the static catalogue.
///
/// Script invocations carry a dynamic key count rather than a static key
/// specification, so their `numkeys` prefix is resolved explicitly.
pub(crate) fn command_key_li<'a>(
  name: &[u8],
  spec: &CommandSpec,
  list: &'a CmdArgLi<'_>,
) -> Vec<&'a [u8]> {
  let arg_li: &[CmdArg<'_>] = list.arg_li();
  let mut key_li = Vec::new();
  if is_script_cmd(name) {
    let num_key = arg_li
      .get(2)
      .map(CmdArg::as_bytes)
      .and_then(|raw| from_utf8(raw).ok())
      .and_then(|text| text.parse::<usize>().ok())
      .unwrap_or(0);
    for arg in arg_li.iter().skip(3).take(num_key) {
      key_li.push(arg.as_bytes());
    }
    return key_li;
  }
  for key_spec in spec.key_spec_li {
    let Ok(Some(index_li)) = key_index_li(key_spec, arg_li) else {
      continue;
    };
    for idx in index_li {
      if let Some(arg) = arg_li.get(idx) {
        key_li.push(arg.as_bytes());
      }
    }
  }
  key_li
}

/// Extracts every key argument of one raw command argument list.
pub(crate) fn raw_key_li<'a>(
  name: &'a [u8],
  spec: &CommandSpec,
  raw_li: &'a [Vec<u8>],
) -> Vec<Vec<u8>> {
  let mut arg_li = Vec::with_capacity(raw_li.len().saturating_add(1));
  arg_li.push(CmdArg::Borrowed(name));
  arg_li.extend(raw_li.iter().map(|arg| CmdArg::Borrowed(arg.as_slice())));
  let list = CmdArgLi::from_arg_li(arg_li);
  command_key_li(name, spec, &list)
    .into_iter()
    .map(<[u8]>::to_vec)
    .collect()
}

/// Whether one invocation names keys of a script or function call.
pub(crate) fn is_script_cmd(name: &[u8]) -> bool {
  [
    b"EVAL".as_slice(),
    b"EVALSHA",
    b"EVAL_RO",
    b"EVALSHA_RO",
    b"FCALL",
    b"FCALL_RO",
  ]
  .iter()
  .any(|cmd| name.eq_ignore_ascii_case(cmd))
}

/// Whether one script invocation may write its declared keys.
pub(crate) fn is_script_write(name: &[u8]) -> bool {
  [b"EVAL".as_slice(), b"EVALSHA", b"FCALL"]
    .iter()
    .any(|cmd| name.eq_ignore_ascii_case(cmd))
}

/// Whether one invocation mutates keys or data and must invalidate them.
pub(crate) fn is_write_invocation(spec: &CommandSpec) -> bool {
  !spec.command_flag.contains(CmdFlags::CMD_READONLY)
    && (spec.command_flag.contains(CmdFlags::CMD_WRITE)
      || spec.acl_cat.contains(AclCatFlags::WRITE))
}

/// Whether one invocation is a read-only key access that may arm tracking.
pub(crate) fn is_read_invocation(spec: &CommandSpec) -> bool {
  spec.command_flag.contains(CmdFlags::CMD_READONLY)
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Counts logical-to-physical scope bindings and physical scope lists.
  #[must_use]
  pub fn tracking_phys_binding_cnt(&self) -> (usize, usize) {
    self.tracking.borrow().phys_binding_cnt()
  }
  /// Updates the tracked-key byte bound of this core's tracking table.
  pub fn set_tracking_key_byte_max(&self, max: usize) {
    self.tracking.borrow_mut().set_key_byte_max(max);
  }
  /// Updates the BCAST prefix count bound of tracking clients on this core.
  pub fn set_tracking_prefix_max(&self, max: usize) {
    self.tracking.borrow_mut().set_prefix_max(max);
  }
  /// Updates the tracking client count bound of this core's tracking table.
  pub fn set_tracking_client_max(&self, max: usize) {
    self.tracking.borrow_mut().set_client_max(max);
  }
  /// Number of parked tracking clients on this core.
  #[must_use]
  pub fn tracking_parked_cnt(&self) -> usize {
    self.tracking.borrow().parked_cnt()
  }
  /// Number of tracked key bytes held by this core.
  #[must_use]
  pub fn tracking_key_byte_cnt(&self) -> usize {
    self.tracking.borrow().key_byte_cnt()
  }
}

/// Resets the one-shot caching flag when a new non-client command begins.
pub(crate) fn begin_command(cfg: &mut TrackingCfg, is_client: bool, in_multi: bool) {
  if !in_multi && cfg.caching && !cfg.prev_client {
    cfg.caching = false;
  }
  cfg.prev_client = is_client;
}
