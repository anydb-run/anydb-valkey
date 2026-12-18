use super::*;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ProtocolServerSpi
  for ValkeyServer<B, W, P>
{
  type Conn = ValkeyConn;
  type Idle = ValkeyIdle;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> CoreResult<HandshakeOutcome<Self::Conn>, BaseError> {
    self
      .login(raw, abort)
      .await
      .map(HandshakeOutcome::Conn)
      .map_err(BaseError::from)
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let mut conn = conn;
    let kill_src = AbortSource::new();
    let kill_tok = kill_src.token();
    let org = conn.session.org_id();
    if let Some(identity) = &conn.session.identity
      && self.stale_login(
        org,
        identity.role_name.as_str(),
        conn.session.acl_sync.watermark,
      )
    {
      self.close_conn(conn).await;
      return RunOutcome::Closed;
    }
    self.active.register(&conn.session, kill_src);
    let mut handled = false;
    loop {
      if abort.is_aborted() || kill_tok.is_aborted() {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      // A feed gap or a commit that outran the cached watermark re-confirms
      // the active policy before the next command, push or replication frame.
      if self.active_acl_stale(&conn.session)
        && !matches!(
          self.revalidate_active_acl(&mut conn.session).await,
          Ok(true)
        )
      {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      // The flush is unconditional because the connection that drained the
      // mesh inbox may have unsubscribed between the wake and this boundary;
      // its drain still has to deliver to every local subscriber.
      if !self.flush_push(&mut conn).await {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      let clean = conn.is_clean_idle();
      if handled && clean && idle_park_delay.is_zero() {
        return self.park_conn(conn, abort).await;
      }
      // WATCH and MULTI can keep the connection pinned indefinitely.
      // Hand off committed changes before waiting for another pipeline.
      if !clean && !conn.session.usage.is_zero() && conn.wire.buffered_byte() == 0 {
        conn.session.try_handoff_usage();
      }
      let ready = if handled && clean {
        // A targeted `CLIENT KILL` must interrupt a parked read immediately,
        // instead of waiting for the idle delay to expire or for one more
        // command to arrive before `kill_tok` is checked again.
        match select(
          await_either_abort(&abort, &kill_tok),
          timeout(idle_park_delay, conn.wire.wait_readable()),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(Ok(result)) => result,
          Either::Right(Err(_)) if conn.wire.is_clean_idle() => {
            return self.park_conn(conn, abort).await;
          }
          // A partial frame is already buffered, so the read below must run to
          // completion instead of being raced against a push or a timeout.
          Either::Right(Err(_)) => Ok(()),
        }
      } else if conn.session.subscribed || conn.session.monitor.is_some() {
        // A subscribed or monitoring connection is never a clean idle one, so
        // a push has to interrupt the read instead of waiting for the next
        // command, otherwise the frame would sit in the outbox forever.
        let wake = self.await_outbound(&conn.session);
        match select(
          await_either_abort(&abort, &kill_tok),
          select(conn.wire.wait_readable(), wake),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(Either::Left(result)) => result,
          Either::Right(Either::Right(())) => continue,
        }
      } else {
        match select(
          await_either_abort(&abort, &kill_tok),
          conn.wire.wait_readable(),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(result) => result,
        }
      };
      let Ok(()) = ready else {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      };
      // The readiness wait consumed nothing and costs no thread CPU. Request
      // decode, command execution, reply encoding and the real write syscall
      // CPU all share one per-request meter; socket wait does not advance it.
      conn.out.clear();
      let mut control = SessionControl::Continue;
      // One absorbed `GET` run shares one storage round trip and one reply
      // window; frames the fast path drops replay through the normal path.
      let mut pending: VecDeque<Vec<Vec<u8>>> = VecDeque::new();
      // One bounded batch shares a single monotonic reading. Every statement
      // budget of the batch reuses it, and the batch flushes one reply buffer
      // with one zero-copy write.
      let mut squash = MultiCommandSquasher::new(Instant::now());
      conn.session.begin_batch(squash.started());
      let mut first = true;
      let mut write_meter: Option<(UsageScope, CpuMeter, u64, bool)> = None;
      loop {
        let (limit, unavailable) = match self
          .resolve_request_budget(&conn.session, &abort, &kill_tok)
          .await
        {
          CpuBudget::Limit(limit) => (limit, false),
          CpuBudget::Canceled => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          CpuBudget::Unavailable => (None, true),
        };
        let mut meter = CpuMeter::new(limit);
        if pending.is_empty() {
          let decoded = if first {
            meter
              .track(conn.wire.read_command_into(&mut conn.arg_buf))
              .await
          } else {
            meter.bill(|| conn.wire.take_buffered_command_into(&mut conn.arg_buf))
          };
          let decoded = match decoded {
            Ok(res) => res,
            Err(_) => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
          };
          match decoded {
            Ok(true) => {}
            Ok(false) if first => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
            Ok(false) => break,
            Err(_) => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
          }
        } else if let Some(frame) = pending.pop_front() {
          conn.arg_buf = frame;
        }
        if first {
          first = false;
          handled = true;
        }
        squash.begin_frame();
        // The slow-log threshold is the one semantic use that still needs the
        // duration of an individual command.
        let started = Instant::now();
        let scope = conn.session.usage_scope();
        let limited;
        if unavailable {
          let out_start = conn.out.len();
          if put_err_msg(&mut conn.out, b"CPU group policy unavailable").is_err() {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          if conn.session.in_multi {
            conn.session.txn.dirty = true;
          }
          let reply_byte = byte_cnt(conn.out.len().saturating_sub(out_start));
          conn.session.charge_command(
            scope,
            CommandUsage {
              net_byte: request_byte(&conn.arg_buf).saturating_add(reply_byte),
              cpu_ns: meter.used_ns(),
              ..CommandUsage::default()
            },
          );
          control = SessionControl::Continue;
          limited = false;
          let used = meter.used_ns();
          write_meter = Some((scope, meter, used, limited));
        } else {
          // A replay queue must never share a run with frames still sitting in
          // the wire buffer: those frames were pipelined after the queued ones,
          // so absorbing them here would answer them ahead of the queue. With a
          // non-empty queue every frame replays through the dispatcher, which
          // keeps the reply stream in wire order.
          let is_replica = self.repl.borrow().is_replica(conn.session.data_scope());
          if pending.is_empty()
            && batch_gate_open(&conn.session, &conn.arg_buf, &squash, self.auth.admin_plane)
          {
            let mut batcher = CoreReadBatcher::new();
            let first_frame = take(&mut conn.arg_buf);
            let absorbed = meter.bill(|| batcher.absorb(&mut conn.wire, first_frame, &mut squash));
            if !matches!(absorbed, Ok(Ok(()))) {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
            let out_mark = conn.out.len();
            let Some(outcome) = self
              .exec_fused_batch(FusedBatchCtx {
                session: &mut conn.session,
                batch: FusedBatch::Read(&mut batcher),
                out: &mut conn.out,
                out_mark,
                scope,
                started: squash.started(),
                abort: &abort,
                kill_tok: &kill_tok,
                meter: &mut meter,
              })
              .await
            else {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            };
            for frame in batcher.take_rest(outcome.replied()) {
              pending.push_back(frame);
            }
            self.active.sync(&conn.session);
            control = SessionControl::Continue;
            limited = outcome.cpu_limited > 0;
            let used = meter.used_ns();
            write_meter = Some((scope, meter, used, limited));
            // `absorb` took the leading frame out of `arg_buf`, so every frame
            // the run left unanswered sits in `pending` and the loop below
            // replays them one by one in wire order.
          } else if pending.is_empty()
            && write_gate_open(
              &conn.session,
              is_replica,
              &conn.arg_buf,
              &squash,
              self.auth.admin_plane,
            )
          {
            let mut batcher = CoreWriteBatcher::new();
            let first_frame = take(&mut conn.arg_buf);
            let absorbed = meter.bill(|| batcher.absorb(&mut conn.wire, first_frame, &mut squash));
            if !matches!(absorbed, Ok(Ok(()))) {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
            let out_mark = conn.out.len();
            let Some(outcome) = self
              .exec_fused_batch(FusedBatchCtx {
                session: &mut conn.session,
                batch: FusedBatch::Write(&mut batcher),
                out: &mut conn.out,
                out_mark,
                scope,
                started: squash.started(),
                abort: &abort,
                kill_tok: &kill_tok,
                meter: &mut meter,
              })
              .await
            else {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            };
            for frame in batcher.take_rest(outcome.replied()) {
              pending.push_back(frame);
            }
            self.active.sync(&conn.session);
            control = SessionControl::Continue;
            limited = outcome.cpu_limited > 0;
            let used = meter.used_ns();
            write_meter = Some((scope, meter, used, limited));
          } else {
            control = match self
              .execute_until_metered(
                &mut conn.session,
                CommandIo {
                  arg_li: &conn.arg_buf,
                  out: &mut conn.out,
                  abort: &kill_tok,
                },
                await_either_abort(&abort, &kill_tok),
                &mut meter,
              )
              .await
            {
              Ok(control) => control,
              Err(_) => {
                self.close_conn(conn).await;
                return RunOutcome::Closed;
              }
            };
            self.record_command(&conn.session, &conn.arg_buf, elapsed_us(started));
            self.active.sync(&conn.session);
            limited = meter.check().is_err();
            let used = meter.used_ns();
            write_meter = Some((scope, meter, used, limited));
          }
        }
        if let Some(lease) = conn.session.lease.take() {
          if conn.id != 0 {
            self.guard.borrow_mut().insert(conn.id, lease);
          } else {
            conn.lease = Some(lease);
          }
        }
        if control != SessionControl::Continue || abort.is_aborted() || kill_tok.is_aborted() {
          break;
        }
        // A peer that pipelines faster than it reads must not keep one batch
        // alive forever; the remaining buffered frames are served by the next
        // batch after this reply buffer has been flushed. Replay frames still
        // owe their answers inside this very batch, so the budget break fires
        // only once the queue has drained; a replayed frame re-enters the loop
        // with the budget exhausted and answers through the dispatcher.
        if !squash.has_room() && pending.is_empty() {
          break;
        }
      }
      let Some((scope, mut meter, before_write, limited)) = write_meter else {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      };
      // A request that already crossed its budget still gets one final error
      // reply; the write that carries it is no longer billed to that request.
      let write = if meter.check().is_err() {
        Ok(conn.wire.write_reply(&mut conn.out).await)
      } else {
        meter.track(conn.wire.write_reply(&mut conn.out)).await
      };
      // Reply bytes were charged per command from the encoded buffer length.
      conn.wire.take_tx_byte();
      let write_cpu = meter.used_ns().saturating_sub(before_write);
      if write_cpu > 0 {
        conn.session.charge_command(
          scope,
          CommandUsage {
            cpu_ns: write_cpu,
            ..CommandUsage::default()
          },
        );
      }
      let write = match write {
        Ok(result) => result,
        Err(_) => {
          self.close_conn(conn).await;
          return RunOutcome::Closed;
        }
      };
      let overrun = meter.check().is_err();
      if write.is_err() || (overrun && !limited) || control == SessionControl::Close {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      if control == SessionControl::Replica {
        // A replica transport ends with the socket; returning the outcome here
        // keeps the driver's close path identical for every terminal state.
        let _result = self.serve_replica(&mut conn, &abort, &kill_tok).await;
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      conn.session.buffered_byte = conn.wire.buffered_byte();
      conn.session.partial_frame = conn.session.buffered_byte > 0;
    }
  }

  async fn resume(
    &self,
    idle: ResumedConn<Self::Idle>,
    abort: AbortToken,
  ) -> CoreResult<Self::Conn, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let ResumedConn {
      io,
      tls,
      session,
      rx_prefix,
      ..
    } = idle;
    let peer = session.peer;
    // A parked session may predate a local or CDC ACL commit. Re-sync the
    // org documents and revalidate the authenticated user before the socket
    // returns to the active loop; a deleted or disabled user and a changed
    // policy close the connection instead of resuming with stale privileges.
    let refreshed_wm = self.revalidate_idle_acl(&session).await?;
    let mut session = session.rebuild_session()?;
    if let Some((org_id, tso)) = refreshed_wm {
      session.acl_sync.watermark = Some((org_id, tso));
    }
    session.usage_sink = self.usage.as_ref().map(UsageSender::sink);
    Ok(ValkeyConn {
      wire: ValkeyWire::with_prefix(stream_from_idle(io, tls), peer, &rx_prefix),
      session,
      arg_buf: Vec::new(),
      out: LocalBufMut::new(),
      lease: None,
      id: 0,
    })
  }

  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    let Some(identity) = slot.identity.as_deref() else {
      return InlineOutcome::Unpark;
    };
    if self.usage.is_some()
      || self
        .cpu_policy
        .limit(identity.org_id, identity.role_id)
        .is_some()
    {
      return InlineOutcome::Unpark;
    }
    if !matches!(self.idle_acl_needs_reload(slot, identity), Ok(false)) {
      return InlineOutcome::Unpark;
    }
    let mut decoder = RequestDecoder::new(rx_buf);
    let request = match decoder.next_request() {
      Ok(Some(request)) => request,
      Ok(None) | Err(_) => return InlineOutcome::Unpark,
    };
    let consumed = decoder.position();
    if consumed > MAX_INLINE_LINE && matches!(&request, Request::Inline(_)) {
      return InlineOutcome::Close;
    }
    let arg_li = match request {
      Request::Frame(frame) => match CmdArgLi::from_frame(&frame) {
        Ok(list) => list
          .arg_li()
          .iter()
          .map(|arg| arg.as_bytes().to_vec())
          .collect::<Vec<_>>(),
        Err(_) => return InlineOutcome::Unpark,
      },
      Request::Inline(arg_li) => arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect(),
    };
    let Some(name) = arg_li.first() else {
      return InlineOutcome::Unpark;
    };
    if !name.eq_ignore_ascii_case(b"PING")
      || arg_li.len() != 1
      || !slot.policy.allows_command(b"PING")
    {
      // A message argument or a denied PING must reach the normal handler so
      // the echo and the ACL verdict stay identical to the active path.
      return InlineOutcome::Unpark;
    }
    let mut out = LocalBufMut::new();
    if put_pong(&mut out).is_err() {
      return InlineOutcome::Close;
    }
    tx_buf.extend_from_slice(out.as_slice());
    InlineOutcome::Handled { consumed }
  }

  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    let Some(expected) = self.cancel.borrow().get(&id).copied() else {
      return false;
    };
    secret_match(secret, &expected)
  }
}
