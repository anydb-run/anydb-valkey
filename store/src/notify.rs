//! Keyspace event configuration flags and commit-time event collection.
//!
//! The store records one [`NotifyEvent`] per user key changed by a committed
//! mutation batch. Event collection runs only when the shared flag cell is
//! configured with at least one output class, so a disabled configuration pays
//! one cell read per commit and allocates nothing.

use core::{
  cell::{Cell, RefCell},
  fmt::{self, Display},
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::{MutOp, MutationEntry};

use crate::{ValkeyMeta, key::parse_meta_key, meta::decode_meta};

/// Bit flags of the `notify-keyspace-events` configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NotifyFlags(u32);

impl NotifyFlags {
  /// `K`: publish `__keyspace@<db>__:<key>` messages.
  pub const KEYSPACE: Self = Self(1 << 0);
  /// `E`: publish `__keyevent@<db>__:<event>` messages.
  pub const KEYEVENT: Self = Self(1 << 1);
  /// `g`: generic commands (`DEL`, `EXPIRE`, `RENAME`, ...).
  pub const GENERIC: Self = Self(1 << 2);
  /// `$`: string commands.
  pub const STRING: Self = Self(1 << 3);
  /// `l`: list commands.
  pub const LIST: Self = Self(1 << 4);
  /// `s`: set commands.
  pub const SET: Self = Self(1 << 5);
  /// `h`: hash commands.
  pub const HASH: Self = Self(1 << 6);
  /// `z`: sorted-set commands.
  pub const ZSET: Self = Self(1 << 7);
  /// `x`: expired key events.
  pub const EXPIRED: Self = Self(1 << 8);
  /// `e`: evicted key events.
  pub const EVICTED: Self = Self(1 << 9);
  /// `t`: stream commands.
  pub const STREAM: Self = Self(1 << 10);
  /// `m`: key-miss events.
  pub const KEY_MISS: Self = Self(1 << 11);
  /// `d`: module events.
  pub const MODULE: Self = Self(1 << 13);
  /// `n`: new key events.
  pub const NEW: Self = Self(1 << 14);
  /// `p`: path-hash events.
  pub const PATH_HASH: Self = Self(1 << 15);
  /// `A`: alias for every class except `m` and `n`.
  pub const ALL: Self = Self(
    Self::GENERIC.0
      | Self::STRING.0
      | Self::LIST.0
      | Self::SET.0
      | Self::HASH.0
      | Self::ZSET.0
      | Self::EXPIRED.0
      | Self::EVICTED.0
      | Self::STREAM.0
      | Self::MODULE.0
      | Self::PATH_HASH.0,
  );

  /// Parses a flag string, returning `None` on an unknown character.
  #[must_use]
  pub fn parse(raw: &str) -> Option<Self> {
    let mut flags = 0_u32;
    for byte in raw.bytes() {
      let bit = match byte {
        b'A' => Self::ALL.0,
        b'g' => Self::GENERIC.0,
        b'$' => Self::STRING.0,
        b'l' => Self::LIST.0,
        b's' => Self::SET.0,
        b'h' => Self::HASH.0,
        b'z' => Self::ZSET.0,
        b'x' => Self::EXPIRED.0,
        b'e' => Self::EVICTED.0,
        b't' => Self::STREAM.0,
        b'm' => Self::KEY_MISS.0,
        b'n' => Self::NEW.0,
        b'd' => Self::MODULE.0,
        b'p' => Self::PATH_HASH.0,
        b'K' => Self::KEYSPACE.0,
        b'E' => Self::KEYEVENT.0,
        _ => return None,
      };
      flags |= bit;
    }
    Some(Self(flags))
  }

  /// Whether no flag at all is set.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Whether any bit of `other` is set.
  #[inline]
  #[must_use]
  pub const fn has(self, other: Self) -> bool {
    self.0 & other.0 != 0
  }

  /// Whether at least one delivery channel (`K` or `E`) is enabled.
  #[inline]
  #[must_use]
  pub const fn has_output(self) -> bool {
    self.has(Self::KEYSPACE) || self.has(Self::KEYEVENT)
  }

  /// Raw bit mask.
  #[inline]
  #[must_use]
  pub const fn bits(self) -> u32 {
    self.0
  }
}

impl Display for NotifyFlags {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let all = (self.0 & Self::ALL.0) == Self::ALL.0;
    if all {
      f.write_str("A")?;
    } else {
      const CLASS_STR: [(NotifyFlags, char); 11] = [
        (NotifyFlags::GENERIC, 'g'),
        (NotifyFlags::STRING, '$'),
        (NotifyFlags::LIST, 'l'),
        (NotifyFlags::SET, 's'),
        (NotifyFlags::HASH, 'h'),
        (NotifyFlags::ZSET, 'z'),
        (NotifyFlags::EXPIRED, 'x'),
        (NotifyFlags::EVICTED, 'e'),
        (NotifyFlags::STREAM, 't'),
        (NotifyFlags::MODULE, 'd'),
        (NotifyFlags::PATH_HASH, 'p'),
      ];
      for (flag, ch) in CLASS_STR {
        if self.has(flag) {
          f.write_str(ch.encode_utf8(&mut [0_u8; 4]))?;
        }
      }
    }
    if self.has(Self::NEW) {
      f.write_str("n")?;
    }
    if self.has(Self::KEYSPACE) {
      f.write_str("K")?;
    }
    if self.has(Self::KEYEVENT) {
      f.write_str("E")?;
    }
    if self.has(Self::KEY_MISS) {
      f.write_str("m")?;
    }
    Ok(())
  }
}

/// Semantic mapping of one command invocation to keyspace events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotifyMode {
  /// One event name and class for every changed key.
  Standard {
    /// Event name published in the keyevent channel.
    event: &'static str,
    /// Event class bit.
    class: NotifyFlags,
  },
  /// String write that also emits `expire` when the key carries a TTL.
  Set {
    /// Event name of the write itself.
    event: &'static str,
  },
  /// Expiry command: metadata updates emit `expire`, drops emit `del`.
  Expire,
  /// Rename: source deletion and destination write use distinct event names.
  Rename,
  /// Move: source deletion and destination write use distinct event names.
  Move,
  /// Only a metadata write emits an event; a delete emits nothing.
  PutOnly {
    /// Event name published for the write.
    event: &'static str,
    /// Event class bit.
    class: NotifyFlags,
  },
  /// Background or lazy expiry cleanup.
  Expired,
  /// Memory-limit eviction cleanup.
  Evicted,
}

/// One key event recorded by a committed mutation batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotifyEvent {
  /// Event class bit checked against the configured flags.
  pub class: NotifyFlags,
  /// Event name published in the keyevent channel.
  pub event: &'static str,
  /// User key the event refers to.
  pub key: Vec<u8>,
}

/// One committed batch of key events of a single logical database scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotifyBatch {
  /// Org owning the changed keys.
  pub org_id: OrgId,
  /// Logical database owning the changed keys.
  pub db_id: DatabaseId,
  /// Events of the commit, in command key order.
  pub event_li: Vec<NotifyEvent>,
}

/// Callback receiving committed key events of one store.
pub type NotifySink = Rc<dyn Fn(&NotifyBatch)>;

thread_local! {
  static NOTIFY_MODE: RefCell<Option<NotifyMode>> = const { RefCell::new(None) };
}

/// Restores the outer notification mode when one command invocation ends.
pub struct NotifyModeGuard {
  prev: Option<NotifyMode>,
}

impl Drop for NotifyModeGuard {
  fn drop(&mut self) {
    NOTIFY_MODE.with(|slot| {
      *slot.borrow_mut() = self.prev;
    });
  }
}

/// Installs `mode` as the active command notification mapping.
#[must_use]
pub fn enter_notify_mode(mode: NotifyMode) -> NotifyModeGuard {
  let prev = NOTIFY_MODE.with(|slot| slot.borrow_mut().replace(mode));
  NotifyModeGuard { prev }
}

/// Active command notification mapping, if one is installed.
#[inline]
pub(crate) fn current_notify_mode() -> Option<NotifyMode> {
  NOTIFY_MODE.with(|slot| *slot.borrow())
}

/// Shared flag cell and sink slot carried by one store.
#[derive(Clone)]
pub struct NotifyHandle {
  /// Flags updated by `CONFIG SET`.
  pub flags: Rc<Cell<NotifyFlags>>,
  /// Sink installed by the owning server.
  pub sink: Rc<RefCell<Option<NotifySink>>>,
}

impl NotifyHandle {
  /// Builds a disabled handle with no sink.
  #[must_use]
  pub fn disabled() -> Self {
    Self {
      flags: Rc::new(Cell::new(NotifyFlags::default())),
      sink: Rc::new(RefCell::new(None)),
    }
  }

  /// Current configured flags.
  #[inline]
  #[must_use]
  pub fn flags(&self) -> NotifyFlags {
    self.flags.get()
  }

  /// Updates the configured flags.
  pub fn set_flags(&self, flags: NotifyFlags) {
    self.flags.set(flags);
  }
}

impl Default for NotifyHandle {
  fn default() -> Self {
    Self::disabled()
  }
}

thread_local! {
  static BUILD_NOTIFY: RefCell<Option<NotifyHandle>> = const { RefCell::new(None) };
}

/// Restores the outer build-time notification handle when construction ends.
pub struct NotifyHandleGuard {
  prev: Option<NotifyHandle>,
}

impl Drop for NotifyHandleGuard {
  fn drop(&mut self) {
    BUILD_NOTIFY.with(|slot| {
      *slot.borrow_mut() = self.prev.take();
    });
  }
}

/// Installs `handle` for stores constructed on this thread until the guard drops.
///
/// Engines that embed a store without exposing its constructor, such as the
/// queue engine, inherit the owning core's handle when they are constructed
/// inside this scope. Every later commit then uses the store's own handle and
/// never consults thread-local state.
#[must_use]
pub fn enter_notify_handle(handle: NotifyHandle) -> NotifyHandleGuard {
  let prev = BUILD_NOTIFY.with(|slot| slot.borrow_mut().replace(handle));
  NotifyHandleGuard { prev }
}

/// Build-time notification handle inherited by a newly constructed store.
#[must_use]
pub(crate) fn build_notify_handle() -> NotifyHandle {
  BUILD_NOTIFY.with(|slot| slot.borrow().clone().unwrap_or_default())
}

/// One coalesced metadata mutation of a user key.
struct KeyOp {
  meta_key: Vec<u8>,
  key: Vec<u8>,
  meta: Option<ValkeyMeta>,
}

/// Collects ordered events of one committed mutation batch.
pub(crate) fn collect_events(
  org_id: OrgId,
  mutation_li: &[MutationEntry],
  flags: NotifyFlags,
  mode: NotifyMode,
  old_present: impl Fn(&[u8]) -> Option<bool>,
) -> Vec<NotifyEvent> {
  if !flags.has_output() {
    return Vec::new();
  }
  let mut op_li: Vec<KeyOp> = Vec::new();
  for entry in mutation_li {
    if !matches!(entry.op, MutOp::Put | MutOp::Delete) {
      continue;
    }
    let Some(parsed) = parse_meta_key(&entry.key) else {
      continue;
    };
    if parsed.org_id != org_id {
      continue;
    }
    let meta = if entry.op == MutOp::Put {
      match decode_meta(&entry.value) {
        Ok(meta) => Some(meta),
        Err(_) => continue,
      }
    } else {
      None
    };
    if let Some(slot) = op_li.iter_mut().find(|op| op.key == parsed.key) {
      slot.meta_key = entry.key.clone();
      slot.meta = meta;
    } else {
      op_li.push(KeyOp {
        meta_key: entry.key.clone(),
        key: parsed.key.to_vec(),
        meta,
      });
    }
  }
  let mut out = Vec::new();
  for op in op_li {
    match (mode, op.meta.as_ref()) {
      (NotifyMode::Expired, Some(_)) | (NotifyMode::Evicted, Some(_)) => {}
      (NotifyMode::Expired, None) => {
        push_event(&mut out, flags, NotifyFlags::EXPIRED, "expired", op.key)
      }
      (NotifyMode::Evicted, None) => {
        push_event(&mut out, flags, NotifyFlags::EVICTED, "evicted", op.key)
      }
      (NotifyMode::Rename, Some(_)) => {
        push_event(&mut out, flags, NotifyFlags::GENERIC, "rename_to", op.key);
      }
      (NotifyMode::Rename, None) => {
        push_event(&mut out, flags, NotifyFlags::GENERIC, "rename_from", op.key);
      }
      (NotifyMode::Move, Some(_)) => {
        push_event(&mut out, flags, NotifyFlags::GENERIC, "move_to", op.key);
      }
      (NotifyMode::Move, None) => {
        push_event(&mut out, flags, NotifyFlags::GENERIC, "move_from", op.key);
      }
      (NotifyMode::Expire, Some(_)) => {
        push_event(&mut out, flags, NotifyFlags::GENERIC, "expire", op.key);
      }
      (NotifyMode::Expire, None) => {
        push_event(&mut out, flags, NotifyFlags::GENERIC, "del", op.key);
      }
      (NotifyMode::Standard { event, class }, Some(_)) => {
        maybe_new(&mut out, flags, &op, &old_present);
        push_event(&mut out, flags, class, event, op.key);
      }
      (NotifyMode::Standard { event, class }, None) => {
        push_event(&mut out, flags, class, event, op.key);
      }
      (NotifyMode::Set { event }, Some(meta)) => {
        maybe_new(&mut out, flags, &op, &old_present);
        push_event(&mut out, flags, NotifyFlags::STRING, event, op.key.clone());
        if meta.expire_at_ms != 0 {
          push_event(&mut out, flags, NotifyFlags::GENERIC, "expire", op.key);
        }
      }
      (NotifyMode::Set { .. }, None) => {
        push_event(&mut out, flags, NotifyFlags::GENERIC, "del", op.key);
      }
      (NotifyMode::PutOnly { event, class }, Some(_)) => {
        maybe_new(&mut out, flags, &op, &old_present);
        push_event(&mut out, flags, class, event, op.key);
      }
      (NotifyMode::PutOnly { .. }, None) => {}
    }
  }
  out
}

/// Emits the `new` notification when the key did not exist before the commit.
fn maybe_new(
  out: &mut Vec<NotifyEvent>,
  flags: NotifyFlags,
  op: &KeyOp,
  old_present: &impl Fn(&[u8]) -> Option<bool>,
) {
  if flags.has(NotifyFlags::NEW) && old_present(&op.meta_key) == Some(false) {
    out.push(NotifyEvent {
      class: NotifyFlags::NEW,
      event: "new",
      key: op.key.clone(),
    });
  }
}

/// Appends one event when its class is enabled.
fn push_event(
  out: &mut Vec<NotifyEvent>,
  flags: NotifyFlags,
  class: NotifyFlags,
  event: &'static str,
  key: Vec<u8>,
) {
  if flags.has(class) {
    out.push(NotifyEvent { class, event, key });
  }
}
