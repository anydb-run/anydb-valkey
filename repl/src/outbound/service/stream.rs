use super::*;

impl OutboundStream {
  /// Builds one stream bound to an exported scope.
  ///
  /// # Errors
  ///
  /// Forwards a backlog bound rejection or an entropy-source failure.
  pub(super) fn new(scope: ReplScope, phys_db: PhysDb, version: RespVersion) -> Result<Self> {
    let mut key_bytes = [0_u8; 32];
    getrandom::fill(&mut key_bytes).map_err(Error::Entropy)?;
    let cfg = ReplCfg {
      scope,
      max_backlog_bytes: DEFAULT_BACKLOG_BYTES,
      version,
    };
    Ok(Self {
      repl: OutboundRepl::new(cfg)?,
      phys_db,
      encoder: ValkeyCdcEncoder::new(OutboundCfg::new(
        scope.org_id,
        scope.db_id,
        phys_db,
        version,
      )),
      base_offset: 0,
      segment_li: VecDeque::new(),
      last_commit_ts: 0,
      last_start_ts: 0,
      open_txn: None,
      slice_key: SliceDigestKey::from_bytes(key_bytes),
      resolved_ts: 0,
      append_fail: false,
      link_map: BTreeMap::new(),
      ack_notify: Rc::new(Notify::new()),
    })
  }

  /// Appends every not-yet-encoded commit group of one CDC batch.
  ///
  /// The encoder runs inside one undo-journal session and only commits after
  /// every group encoded and the combined frame bytes reached the backlog, so a
  /// failure rolls both the offset and the projection state back. A slice of a
  /// transaction larger than `batch_max` keeps the transaction open until the
  /// slice whose `resolved_ts` covers its commit timestamp. Previously
  /// projected slices are recognized by their keyed `SliceSpan` boundary; an
  /// exact replay is skipped while an overlapping or out-of-order slice is
  /// rejected before it can duplicate or reorder projected rows.
  ///
  /// # Errors
  ///
  /// Forwards the first projection or offset failure without publishing any
  /// frame of the batch.
  pub(super) fn append_change_li(
    &mut self,
    change_li: &[CdcChange],
    resolved_ts: u64,
  ) -> Result<(usize, bool)> {
    let prev_resolved = self.resolved_ts;
    let prev_commit = self.last_commit_ts;
    let prev_start = self.last_start_ts;
    let mut state = EncodeState {
      new_open: self.open_txn.clone(),
      new_last: self.last_commit_ts,
      new_last_start_ts: self.last_start_ts,
      added_span_li: Vec::new(),
      frame_li: Vec::new(),
      applied: 0,
    };
    self.encoder.begin_session();
    let outcome = self.encode_and_publish(change_li, resolved_ts, &mut state);
    let end_li = match outcome {
      Ok(end_li) => end_li,
      Err(err) => {
        self.encoder.rollback_session();
        return Err(err);
      }
    };
    self.encoder.commit_session();
    self.open_txn = None;
    if let Some(mut open) = state.new_open {
      if !state.added_span_li.is_empty() {
        let mut span_li = open.span_li;
        Rc::make_mut(&mut span_li).extend(state.added_span_li);
        open.span_li = span_li;
      }
      self.open_txn = Some(open);
    }
    self.last_commit_ts = state.new_last;
    self.last_start_ts = state.new_last_start_ts;
    for (end, commit_ts) in end_li {
      self.segment_li.push_back((end, commit_ts));
    }
    self.prune();
    self.resolved_ts = self.resolved_ts.max(resolved_ts);
    let progressed = self.resolved_ts > prev_resolved
      || self.last_commit_ts > prev_commit
      || self.last_start_ts > prev_start;
    if progressed {
      // Wake any parked `WAIT` caller that was waiting for projection to cover
      // its session write timestamp.
      self.ack_notify.notify_waiter_li();
      self.ack_notify.notify_one();
    }
    Ok((state.applied, progressed))
  }

  /// Encodes one batch and publishes its combined frames atomically.
  pub(super) fn encode_and_publish(
    &mut self,
    change_li: &[CdcChange],
    resolved_ts: u64,
    state: &mut EncodeState,
  ) -> Result<Vec<(u64, u64)>> {
    self.encode_group_li(change_li, resolved_ts, state)?;
    let start_offset = self.repl.identity().offset();
    let mut end_li = Vec::with_capacity(state.frame_li.len());
    let mut cursor = start_offset;
    let mut total = 0_usize;
    for (commit_ts, bytes) in &state.frame_li {
      total = total
        .checked_add(bytes.len())
        .ok_or(Error::OffsetOverflow)?;
      let len = u64::try_from(bytes.len()).map_err(|_| Error::OffsetOverflow)?;
      cursor = cursor.checked_add(len).ok_or(Error::OffsetOverflow)?;
      end_li.push((cursor, *commit_ts));
    }
    let mut combined = Vec::with_capacity(total);
    for (_, bytes) in &state.frame_li {
      combined.extend_from_slice(bytes);
    }
    if !combined.is_empty() {
      if self.append_fail {
        self.append_fail = false;
        return Err(Error::Backlog);
      }
      self.repl.append(&combined)?;
    }
    Ok(end_li)
  }

  /// Encodes every new slice of the incoming ordered CDC batch.
  pub(super) fn encode_group_li(
    &mut self,
    change_li: &[CdcChange],
    resolved_ts: u64,
    state: &mut EncodeState,
  ) -> Result<()> {
    let mut start = 0_usize;
    while start < change_li.len() {
      let commit_ts = change_li[start].commit_ts.get();
      let start_ts = change_li[start].start_ts.get();
      let mut end = start + 1;
      while end < change_li.len()
        && change_li[end].commit_ts.get() == commit_ts
        && change_li[end].start_ts.get() == start_ts
      {
        end += 1;
      }
      let slice = &change_li[start..end];
      let complete = resolved_ts >= commit_ts;
      let position = (commit_ts, start_ts);
      let last_position = (state.new_last, state.new_last_start_ts);
      let mut active: Option<&[CdcChange]> = None;
      let mut finalize = false;
      if let Some(open) = state.new_open.take() {
        if open.commit_ts == commit_ts && open.start_ts == start_ts {
          let span = SliceSpan::of(slice, &self.slice_key, &self.encoder)?;
          if let Some(span) = span {
            match classify_slice(open.span_li.as_slice(), &state.added_span_li, &span)? {
              SliceMatch::Duplicate => {
                if complete {
                  finalize = true;
                } else {
                  state.new_open = Some(open);
                }
              }
              SliceMatch::New => {
                check_slice_bound(open.span_li.as_slice(), &state.added_span_li, &span)?;
                active = Some(slice);
                state.added_span_li.push(span);
                if !complete {
                  state.new_open = Some(open);
                }
              }
            }
          } else {
            if complete {
              finalize = true;
            } else {
              state.new_open = Some(open);
            }
          }
        } else if position <= last_position {
          state.new_open = Some(open);
        } else {
          return Err(Error::Protocol("out-of-order outbound transaction slice"));
        }
      } else if position > last_position {
        if !complete {
          let span = SliceSpan::of(slice, &self.slice_key, &self.encoder)?;
          if let Some(span) = span {
            check_slice_bound(&[], &[], &span)?;
            active = Some(slice);
            state.added_span_li.clear();
            state.added_span_li.push(span);
            state.new_open = Some(OpenTxn {
              commit_ts,
              start_ts,
              span_li: Rc::new(Vec::new()),
            });
          }
        } else {
          active = Some(slice);
        }
      }
      if let Some(active_slice) = active {
        let encoded = self.encode_one_group(active_slice, complete, resolved_ts)?;
        if let Some(frame) = encoded {
          state.frame_li.push((commit_ts, frame));
          state.applied = state.applied.saturating_add(1);
        }
      } else if finalize {
        let encoded = self.encode_one_group(&[], true, resolved_ts)?;
        if let Some(frame) = encoded {
          state.frame_li.push((commit_ts, frame));
          state.applied = state.applied.saturating_add(1);
        }
      }
      if complete
        && (active.is_some() || finalize)
        && position > (state.new_last, state.new_last_start_ts)
      {
        state.new_last = commit_ts;
        state.new_last_start_ts = start_ts;
      }
      start = end;
    }
    Ok(())
  }

  /// Encodes one commit group through the shared outbound encoder.
  pub(super) fn encode_one_group(
    &mut self,
    slice: &[CdcChange],
    complete: bool,
    resolved_ts: u64,
  ) -> Result<Option<Vec<u8>>> {
    let mutation_li: Vec<LogicalMutation<'_>> = slice
      .iter()
      .map(|change| LogicalMutation {
        key: &change.key,
        change: change.mutation_change(),
        old_value: change.old_value.as_deref(),
        start_ts: change.start_ts,
        commit_ts: change.commit_ts,
        origin: change.origin,
      })
      .collect();
    let batch = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(resolved_ts),
      mutation_li: &mutation_li,
    };
    let frame = self.encoder.encode_txn_slice(&batch, complete)?;
    Ok(frame.map(|frame| frame.bytes))
  }

  /// Drops segment boundaries the backlog no longer retains.
  pub(super) fn prune(&mut self) {
    let earliest = self.repl.backlog().earliest_offset();
    while self
      .segment_li
      .front()
      .is_some_and(|(end, _)| *end <= earliest)
    {
      if let Some((end, _)) = self.segment_li.pop_front() {
        self.base_offset = end;
      }
    }
  }

  /// Offset a full resync at `snapshot_ts` must start streaming from.
  pub(super) fn snapshot_offset(&self, snapshot_ts: u64) -> u64 {
    let mut offset = self.base_offset;
    for (end, commit_ts) in &self.segment_li {
      if *commit_ts > snapshot_ts {
        return offset;
      }
      offset = *end;
    }
    self.repl.identity().offset()
  }

  /// Target log end offset for `target_ts`, or `None` when not projected yet.
  pub(super) fn target_offset_for_ts(&self, target_ts: u64) -> Option<u64> {
    if target_ts == 0 {
      return Some(0);
    }
    if self.resolved_ts < target_ts && self.last_commit_ts < target_ts {
      return None;
    }
    Some(self.snapshot_offset(target_ts))
  }

  /// Replicas that acknowledged at least the end offset of `target_ts`.
  pub(super) fn count_acked_at_ts(&self, target_ts: u64) -> usize {
    let Some(offset) = self.target_offset_for_ts(target_ts) else {
      return 0;
    };
    self.repl.count_acked_at(offset)
  }

  /// Highest commit timestamp fully acknowledged by a replica at `ack_offset`.
  pub(super) fn acked_ts(&self, ack_offset: u64) -> u64 {
    if ack_offset < self.base_offset {
      return 0;
    }
    for &(end, commit_ts) in &self.segment_li {
      if end > ack_offset {
        return commit_ts.saturating_sub(1);
      }
    }
    self.resolved_ts.max(self.last_commit_ts)
  }

  /// Highest acknowledged commit timestamp of every attached replica.
  pub(super) fn ack_ts_li(&self) -> Vec<u64> {
    self
      .repl
      .replica_li()
      .iter()
      .map(|replica| self.acked_ts(replica.ack_offset))
      .collect()
  }

  /// Registers one replica transport and returns the backlog replica id.
  pub(super) fn attach(&mut self, client_id: u64, ip: &str, port: u16) -> u64 {
    let replica_id = self.repl.attach_replica(ip, port);
    self.link_map.insert(
      client_id,
      LinkSlot {
        replica_id,
        wake: Rc::new(Notify::new()),
      },
    );
    replica_id
  }

  /// Removes one replica transport.
  pub(super) fn detach(&mut self, client_id: u64) -> bool {
    let Some(slot) = self.link_map.remove(&client_id) else {
      return false;
    };
    self.repl.detach_replica(slot.replica_id)
  }

  /// Advances the acknowledgement offset of one replica transport.
  pub(super) fn ack(&mut self, client_id: u64, offset: u64) -> bool {
    let Some(slot) = self.link_map.get(&client_id) else {
      return false;
    };
    let advanced = self.repl.ack_replica(slot.replica_id, offset);
    if advanced {
      self.ack_notify.notify_waiter_li();
      // A broadcast only wakes queued waiters; the permit closes the window in
      // which a `WAIT` caller read the old count but had not queued yet.
      self.ack_notify.notify_one();
    }
    advanced
  }

  /// Wake handle of one attached replica transport.
  pub(super) fn wake(&self, client_id: u64) -> Option<Rc<Notify>> {
    self
      .link_map
      .get(&client_id)
      .map(|slot| Rc::clone(&slot.wake))
  }

  /// Wakes every attached replica transport.
  pub(super) fn wake_link_li(&self) {
    for slot in self.link_map.values() {
      slot.wake.notify_one();
    }
  }

  /// Wake handle observed by `WAIT` waiters.
  pub(super) fn ack_wait(&self) -> Rc<Notify> {
    Rc::clone(&self.ack_notify)
  }
}
