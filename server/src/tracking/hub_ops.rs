use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_store::PhysDb;
use ihash::{HashSet, HashSetExt};

use super::{
  ClientTrack, Invalidation, KeyEntry, ORDER_STALE_MAX, OrderSlot, PENDING_INV_KEY_MAX,
  PendingInvalidation, ScopeKey, TRACKING_KEY_BYTE_MAX, TRACKING_SCOPE_MAX, TrackingHub,
};

impl TrackingHub {
  /// Removes one client's registration, key entries and prefix subscriptions.
  pub(crate) fn remove_client(&mut self, client_id: u64) {
    self.parked.remove(&client_id);
    self.pending_inv.remove(&client_id);
    self
      .probe_reply
      .retain(|_, slot| slot.source_id != client_id);
    let Some(old) = self.clients.remove(&client_id) else {
      return;
    };
    self.purge_keys(client_id, old.org_id, old.db_id);
    self.remove_prefixes(client_id, &old);
    self.prune_scope((old.org_id, old.db_id));
  }

  /// Keeps one client's registration and keys while its session rests idle.
  pub(crate) fn park_client(&mut self, client_id: u64) {
    if self.clients.contains_key(&client_id) {
      self.parked.insert(client_id);
    }
  }

  /// Whether one tracking client is currently parked in an idle slot.
  #[must_use]
  pub(crate) fn is_parked(&self, client_id: u64) -> bool {
    self.parked.contains(&client_id)
  }

  /// Whether one client has invalidations waiting to be replayed.
  #[must_use]
  pub(crate) fn has_pending(&self, client_id: u64) -> bool {
    self.pending_inv.contains_key(&client_id)
  }

  /// Takes the broken redirect identifier waiting for one resuming client.
  pub(crate) fn take_pending_redirect_broken(&mut self, client_id: u64) -> Option<u64> {
    self
      .pending_inv
      .get_mut(&client_id)
      .and_then(|slot| slot.redir_broken.take())
  }

  /// Records the broken redirect hint and a null flush for a parked client.
  pub(crate) fn queue_redirect_broken(&mut self, org_id: OrgId, client_id: u64, redirect_id: u64) {
    self.queue_pending(org_id, client_id, Vec::new(), true);
    if let Some(slot) = self.pending_inv.get_mut(&client_id) {
      slot.redir_broken = Some(redirect_id);
    }
  }

  /// Queues invalidation frames for a parked or broken client.
  ///
  /// The batch is bounded; an overflow collapses into a single null
  /// invalidation so the client drops its whole cache instead of retaining
  /// stale entries.
  pub(crate) fn queue_pending(
    &mut self,
    org_id: OrgId,
    client_id: u64,
    key_li: Vec<Vec<u8>>,
    null: bool,
  ) {
    let slot = self
      .pending_inv
      .entry(client_id)
      .or_insert_with(|| PendingInvalidation {
        org_id,
        key_li: Vec::new(),
        null: false,
        redir_broken: None,
      });
    if slot.org_id != org_id {
      slot.org_id = org_id;
      slot.key_li.clear();
      slot.null = false;
    }
    if null || slot.null {
      slot.null = true;
      slot.key_li.clear();
      return;
    }
    let add_byte: usize = key_li.iter().map(Vec::len).sum();
    let cur_byte: usize = slot.key_li.iter().map(Vec::len).sum();
    if slot.key_li.len().saturating_add(key_li.len()) > PENDING_INV_KEY_MAX
      || cur_byte.saturating_add(add_byte) > TRACKING_KEY_BYTE_MAX
    {
      slot.null = true;
      slot.key_li.clear();
      if let Some(client) = self.clients.get_mut(&client_id) {
        client.broken_redirect = true;
      }
      return;
    }
    slot.key_li.extend(key_li);
  }

  /// Removes every key slot held by one client inside one logical scope.
  pub(super) fn purge_keys(&mut self, client_id: u64, org_id: OrgId, db_id: DatabaseId) {
    let mut removed = 0_usize;
    let mut removed_byte = 0_usize;
    if let Some(table) = self.scope.get_mut(&(org_id, db_id)) {
      table.keys.retain(|key, entry| {
        if !entry.client_li.contains(&client_id) {
          return true;
        }
        entry.client_li.retain(|&id| id != client_id);
        if entry.client_li.is_empty() {
          removed = removed.saturating_add(1);
          removed_byte = removed_byte.saturating_add(key.len());
          false
        } else {
          true
        }
      });
    }
    if removed > 0 {
      self.key_cnt = self.key_cnt.saturating_sub(removed);
      self.key_byte_cnt = self.key_byte_cnt.saturating_sub(removed_byte);
      self.compact_order();
    }
  }

  /// Removes one client from its BCAST prefix subscriptions.
  pub(super) fn remove_prefixes(&mut self, client_id: u64, old: &ClientTrack) {
    if old.prefix_li.is_empty() {
      return;
    }
    let Some(table) = self.scope.get_mut(&(old.org_id, old.db_id)) else {
      return;
    };
    for prefix in &old.prefix_li {
      let mut empty = false;
      if let Some(ids) = table.prefixes.get_mut(prefix) {
        ids.retain(|&id| id != client_id);
        empty = ids.is_empty();
      }
      if empty {
        table.prefixes.remove(prefix);
      }
    }
  }

  /// Drops an empty scope table and its physical binding.
  pub(super) fn prune_scope(&mut self, scope_key: ScopeKey) {
    let empty = match self.scope.get(&scope_key) {
      Some(table) => table.keys.is_empty() && table.prefixes.is_empty(),
      None => true,
    };
    if empty {
      self.scope.remove(&scope_key);
      self.drop_phys(scope_key);
    }
  }

  /// Drops the physical binding of one logical scope.
  fn drop_phys(&mut self, scope_key: ScopeKey) {
    let Some(phys_db) = self.scope_phys.remove(&scope_key) else {
      return;
    };
    let (org_id, db_id) = scope_key;
    let empty = if let Some(db_li) = self.phys_scope.get_mut(&(org_id, phys_db)) {
      db_li.retain(|&db| db != db_id);
      db_li.is_empty()
    } else {
      false
    };
    if empty {
      self.phys_scope.remove(&(org_id, phys_db));
    }
  }

  /// Records the physical binding of one logical scope.
  pub(super) fn note_phys(&mut self, org_id: OrgId, db_id: DatabaseId, phys_db: PhysDb) {
    let slot = (org_id, db_id);
    if self.scope_phys.get(&slot) == Some(&phys_db) {
      return;
    }
    if !self.scope_phys.contains_key(&slot) && self.scope_phys.len() >= TRACKING_SCOPE_MAX {
      return;
    }
    if let Some(old_phys) = self.scope_phys.insert(slot, phys_db)
      && let Some(db_li) = self.phys_scope.get_mut(&(org_id, old_phys))
    {
      db_li.retain(|&db| db != db_id);
      if db_li.is_empty() {
        self.phys_scope.remove(&(org_id, old_phys));
      }
    }
    let db_li = self.phys_scope.entry((org_id, phys_db)).or_default();
    if !db_li.contains(&db_id) {
      db_li.push(db_id);
    }
  }

  /// Remembers the keys read by one normal-mode tracking client.
  pub(crate) fn remember_keys(
    &mut self,
    client_id: u64,
    org_id: OrgId,
    db_id: DatabaseId,
    phys_db: PhysDb,
    key_li: &[&[u8]],
  ) -> Vec<Invalidation> {
    let pending = self.pending_inv.remove(&client_id);
    let was_parked = self.parked.remove(&client_id);
    let mut out = pending.as_ref().map_or_else(Vec::new, |pending| {
      if pending.null || !pending.key_li.is_empty() {
        vec![Invalidation {
          org_id: pending.org_id,
          source_id: client_id,
          target_id: client_id,
          key_li: pending.key_li.clone(),
          null: pending.null,
          redirected: false,
        }]
      } else {
        Vec::new()
      }
    });
    let Some(client) = self.clients.get(&client_id) else {
      return out;
    };
    if client.bcast {
      return out;
    }
    let scope_key = (org_id, db_id);
    let skip_null = pending.as_ref().is_some_and(|pending| pending.null);
    if skip_null {
      return out;
    }
    // A resumed parked client keeps every key still present in the tracking
    // table; keys absent from it were invalidated (or evicted) while parked
    // and must stay out until the client reads them again.
    if was_parked {
      return out;
    }
    let mut noted = false;
    for key in key_li {
      if !noted {
        self.note_phys(org_id, db_id, phys_db);
        noted = true;
      }
      if key.len() > self.max_key_byte {
        if let Some(client) = self.clients.get(&client_id) {
          push_recipient(client_id, client, key, &mut out);
        }
        if let Some(client) = self.clients.get_mut(&client_id) {
          client.broken_redirect = true;
        }
        continue;
      }
      let seq = self.next_seq;
      self.next_seq = seq.wrapping_add(1);
      let table = self.scope.entry(scope_key).or_default();
      if let Some(entry) = table.keys.get_mut(*key) {
        if !entry.client_li.contains(&client_id) {
          entry.client_li.push(client_id);
        }
        continue;
      }
      table.keys.insert(
        key.to_vec(),
        KeyEntry {
          client_li: vec![client_id],
          seq,
        },
      );
      self.order.push_back(OrderSlot {
        org_id,
        db_id,
        key: key.to_vec(),
        seq,
      });
      self.key_cnt = self.key_cnt.saturating_add(1);
      self.key_byte_cnt = self.key_byte_cnt.saturating_add(key.len());
    }
    self.enforce_key_bound(&mut out);
    out
  }

  /// Invalidates one key of one scope, returning every invalidation frame.
  pub(crate) fn invalidate_key(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: &[u8],
    origin: Option<u64>,
    out: &mut Vec<Invalidation>,
  ) {
    self.collect_recipients(org_id, db_id, key, origin, out);
    let removed = self
      .scope
      .get_mut(&(org_id, db_id))
      .is_some_and(|table| table.keys.remove(key).is_some());
    if removed {
      self.key_cnt = self.key_cnt.saturating_sub(1);
      self.key_byte_cnt = self.key_byte_cnt.saturating_sub(key.len());
      self.prune_scope((org_id, db_id));
      self.compact_order();
    }
  }

  /// Invalidates every key of a physical row in the logical scopes bound to it.
  pub(crate) fn invalidate_phys(
    &mut self,
    org_id: OrgId,
    phys_db: PhysDb,
    key: &[u8],
    origin: Option<u64>,
  ) -> Vec<Invalidation> {
    let db_li = self
      .phys_scope
      .get(&(org_id, phys_db))
      .cloned()
      .unwrap_or_default();
    let mut out = Vec::new();
    for db_id in db_li {
      self.invalidate_key(org_id, db_id, key, origin, &mut out);
    }
    out
  }

  /// Appends every invalidation frame produced by one key change.
  fn collect_recipients(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: &[u8],
    origin: Option<u64>,
    out: &mut Vec<Invalidation>,
  ) {
    let Some(table) = self.scope.get(&(org_id, db_id)) else {
      return;
    };
    if let Some(entry) = table.keys.get(key) {
      for &id in &entry.client_li {
        let Some(client) = self.clients.get(&id) else {
          continue;
        };
        if client.bcast || (client.noloop && origin == Some(id)) {
          continue;
        }
        push_recipient(id, client, key, out);
      }
    }
    for (prefix, ids) in &table.prefixes {
      if !key.starts_with(prefix) {
        continue;
      }
      for &id in ids {
        let Some(client) = self.clients.get(&id) else {
          continue;
        };
        if !client.bcast || (client.noloop && origin == Some(id)) {
          continue;
        }
        push_recipient(id, client, key, out);
      }
    }
  }

  /// Invalidates every key of one logical scope after `FLUSHDB`.
  pub(crate) fn invalidate_scope(&mut self, org_id: OrgId, db_id: DatabaseId) -> Vec<Invalidation> {
    let mut ids = HashSet::new();
    let scope_key = (org_id, db_id);
    let mut removed = 0_usize;
    let mut removed_byte = 0_usize;
    if let Some(table) = self.scope.get_mut(&scope_key) {
      for entry in table.keys.values() {
        ids.extend(entry.client_li.iter().copied());
      }
      removed = table.keys.len();
      removed_byte = table.keys.keys().map(Vec::len).sum();
      table.keys.clear();
    }
    if removed > 0 {
      self.key_cnt = self.key_cnt.saturating_sub(removed);
      self.key_byte_cnt = self.key_byte_cnt.saturating_sub(removed_byte);
      self.compact_order();
    }
    self.prune_scope(scope_key);
    for (&id, client) in &self.clients {
      if client.org_id == org_id && client.db_id == db_id {
        ids.insert(id);
      }
    }
    self.emit_null(org_id, &ids)
  }

  /// Invalidates every key of one org after `FLUSHALL`, retaining BCAST
  /// prefix subscriptions and physical bindings.
  pub(crate) fn invalidate_org(&mut self, org_id: OrgId) -> Vec<Invalidation> {
    let ids: HashSet<u64> = self
      .clients
      .iter()
      .filter(|(_, client)| client.org_id == org_id)
      .map(|(&id, _)| id)
      .collect();
    let mut removed = 0_usize;
    let mut removed_byte = 0_usize;
    let mut dropped_scope_li = Vec::new();
    for (scope_key, table) in &mut self.scope {
      if scope_key.0 != org_id {
        continue;
      }
      removed = removed.saturating_add(table.keys.len());
      removed_byte = removed_byte.saturating_add(table.keys.keys().map(Vec::len).sum::<usize>());
      table.keys.clear();
      if table.prefixes.is_empty() {
        dropped_scope_li.push(*scope_key);
      }
    }
    for scope_key in dropped_scope_li {
      self.scope.remove(&scope_key);
    }
    if removed > 0 {
      self.key_cnt = self.key_cnt.saturating_sub(removed);
      self.key_byte_cnt = self.key_byte_cnt.saturating_sub(removed_byte);
      self.compact_order();
    }
    let stale_scope_li: Vec<ScopeKey> = self
      .scope_phys
      .keys()
      .copied()
      .filter(|scope_key| scope_key.0 == org_id && !self.scope.contains_key(scope_key))
      .collect();
    for scope_key in stale_scope_li {
      self.drop_phys(scope_key);
    }
    self.emit_null(org_id, &ids)
  }

  /// Builds one flush null frame per listed recipient.
  fn emit_null(&self, org_id: OrgId, ids: &HashSet<u64>) -> Vec<Invalidation> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
      let Some(client) = self.clients.get(&id) else {
        continue;
      };
      let Some(target_id) = invalidation_target(id, client) else {
        continue;
      };
      out.push(Invalidation {
        org_id,
        source_id: id,
        target_id,
        key_li: Vec::new(),
        null: true,
        redirected: client.redirect != 0,
      });
    }
    out
  }

  /// Evicts oldest key slots until the table is within its bounds.
  fn enforce_key_bound(&mut self, out: &mut Vec<Invalidation>) {
    let mut broken_li = Vec::new();
    while self.key_cnt > self.max_key || self.key_byte_cnt > self.max_key_byte {
      let Some(slot) = self.order.pop_front() else {
        break;
      };
      let scope_key = (slot.org_id, slot.db_id);
      let removed = self.scope.get_mut(&scope_key).and_then(|table| {
        let matched = table
          .keys
          .get(&slot.key)
          .is_some_and(|entry| entry.seq == slot.seq);
        if matched {
          table.keys.remove(&slot.key)
        } else {
          None
        }
      });
      let Some(entry) = removed else {
        continue;
      };
      self.key_cnt = self.key_cnt.saturating_sub(1);
      self.key_byte_cnt = self.key_byte_cnt.saturating_sub(slot.key.len());
      self.prune_scope(scope_key);
      for id in entry.client_li {
        let Some(client) = self.clients.get(&id) else {
          continue;
        };
        if client.bcast {
          continue;
        }
        push_recipient(id, client, &slot.key, out);
        broken_li.push(id);
      }
    }
    for id in broken_li {
      if let Some(client) = self.clients.get_mut(&id) {
        client.broken_redirect = true;
      }
    }
    self.compact_order();
  }

  /// Reclaims stale order slots so the queue stays proportional to live keys.
  fn compact_order(&mut self) {
    let live = self.key_cnt;
    let limit = live.saturating_mul(2).saturating_add(ORDER_STALE_MAX);
    if self.order.len() <= limit {
      return;
    }
    let scope = &self.scope;
    self.order.retain(|slot| {
      scope
        .get(&(slot.org_id, slot.db_id))
        .and_then(|table| table.keys.get(&slot.key))
        .is_some_and(|entry| entry.seq == slot.seq)
    });
  }
}

/// Adds one invalidation frame for a tracking client, applying redirection.
fn push_recipient(id: u64, client: &ClientTrack, key: &[u8], out: &mut Vec<Invalidation>) {
  let Some(target_id) = invalidation_target(id, client) else {
    return;
  };
  out.push(Invalidation {
    org_id: client.org_id,
    source_id: id,
    target_id,
    key_li: vec![key.to_vec()],
    null: false,
    redirected: client.redirect != 0,
  });
}

/// Resolves the frame target of one client, skipping a broken redirect.
fn invalidation_target(id: u64, client: &ClientTrack) -> Option<u64> {
  if client.redirect == 0 {
    Some(id)
  } else if client.broken_redirect {
    None
  } else {
    Some(client.redirect)
  }
}
