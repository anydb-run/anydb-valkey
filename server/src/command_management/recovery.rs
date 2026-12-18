use std::result::Result as StdResult;

use anydb_admin_proto::parse_u64;
use anydb_base::{EngineKind, TimeoutBudget, UserId};
use anydb_kv::{GcPd, KvClient};
use anydb_org::DEFAULT_ORG;
use anydb_usage::{
  Error as UsageError, GapEvidence, GapRecovery, OperatorIdentity, RecoveryReport, TiKvUsageStore,
  UsageRow, UsageTarget,
};
use anydb_valkey_proto::{put_array_len, put_err_code, put_err_msg, put_integer};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use super::{GAP_RECOVERY_ROW_MAX, ManagementIdentity, SYSTEM_ORG};
use crate::{ValkeyServer, ValkeySession, error::Result};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves the privileged usage gap recovery command on the management
  /// listener. Only a platform organization administrator may call it and the
  /// supplied operator id must match the authenticated session.
  pub(crate) async fn serve_usage_gap_recover(
    &self,
    session: &mut ValkeySession,
    identity: &ManagementIdentity,
    name: &[u8],
    args: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if !identity.platform {
      self.deny_management(session, name, out)?;
      return Ok(());
    }
    if session.policy.check(name, None, &[], 0).is_some() {
      self.deny_management(session, name, out)?;
      return Ok(());
    }
    let [
      engine_raw,
      node_raw,
      epoch_raw,
      seq_raw,
      end_raw,
      operator_raw,
      count_raw,
      rest @ ..,
    ] = args
    else {
      put_err_msg(out, b"invalid gap recovery request")?;
      return Ok(());
    };
    let engine = if engine_raw.eq_ignore_ascii_case(b"pg") {
      EngineKind::Pg
    } else if engine_raw.eq_ignore_ascii_case(b"valkey") {
      EngineKind::Valkey
    } else {
      put_err_msg(out, b"invalid gap recovery engine")?;
      return Ok(());
    };
    let (
      Some(node_id),
      Some(boot_epoch),
      Some(seq),
      Some(end_hour),
      Some(operator_id),
      Some(row_cnt),
    ) = (
      parse_u64(node_raw),
      parse_u64(epoch_raw),
      parse_u64(seq_raw),
      parse_u64(end_raw),
      parse_u64(operator_raw),
      parse_u64(count_raw).and_then(|raw| usize::try_from(raw).ok()),
    )
    else {
      put_err_msg(out, b"invalid gap recovery request")?;
      return Ok(());
    };
    if row_cnt > GAP_RECOVERY_ROW_MAX {
      put_err_msg(out, b"gap recovery evidence is too large")?;
      return Ok(());
    }
    let Some(expected_arg_cnt) = row_cnt.checked_mul(2).and_then(|cnt| cnt.checked_add(7)) else {
      put_err_msg(out, b"invalid gap recovery request")?;
      return Ok(());
    };
    if args.len() != expected_arg_cnt {
      put_err_msg(out, b"invalid gap recovery request")?;
      return Ok(());
    }
    let principal = OperatorIdentity::new(
      identity.org_id.get(),
      &identity.org_name,
      identity.role_id.get(),
      &identity.role_name,
      identity.user_id.map(UserId::get),
      identity.scope,
    );
    let Ok(authorized) = principal.authorize_platform(SYSTEM_ORG.get(), DEFAULT_ORG) else {
      self.deny_management(session, name, out)?;
      return Ok(());
    };
    if authorized.get() != operator_id {
      put_err_code(
        out,
        b"NOPERM",
        b"operator identity does not match the authenticated session",
      )?;
      return Ok(());
    }
    let target = UsageTarget::Engine(engine);
    let mut row_li = Vec::with_capacity(row_cnt);
    for [key, value] in rest.as_chunks::<2>().0 {
      row_li.push(UsageRow::from_parts(target, key, value));
    }
    let recovery = GapRecovery {
      operator: authorized,
      evidence: GapEvidence {
        engine,
        node_id,
        boot_epoch,
        seq,
        end_hour,
        row_li,
      },
    };
    let budget = Self::statement_budget(session);
    let abort = AbortSource::new().token();
    match self
      .execute_gap_recovery(engine, &recovery, budget, &abort)
      .await
    {
      Ok(report) => {
        put_array_len(out, Some(3))?;
        put_integer(out, i64::from(report.recovered_commit_chunk_cnt))?;
        put_integer(out, i64::from(report.total_chunk_cnt))?;
        put_integer(out, i64::from(report.already_confirmed))?;
      }
      Err(UsageError::InvalidUsage | UsageError::StaleWriter | UsageError::CorruptValue) => {
        put_err_msg(out, b"invalid gap recovery evidence")?;
      }
      Err(UsageError::MissingTarget(_)) => {
        put_err_code(out, b"NOPERM", b"gap recovery engine is unavailable")?;
      }
      Err(UsageError::Conflict { .. }) => {
        put_err_code(out, b"CONFLICT", b"gap recovery conflicted")?;
      }
      Err(UsageError::Canceled) => {
        put_err_msg(out, b"gap recovery canceled")?;
      }
      Err(UsageError::Timeout(_)) => {
        put_err_msg(out, b"gap recovery timed out")?;
      }
      Err(_) => {
        put_err_msg(out, b"gap recovery failed")?;
      }
    }
    Ok(())
  }

  /// Runs one recovery against the engine keyspaces reachable from this
  /// management listener.
  async fn execute_gap_recovery(
    &self,
    engine: EngineKind,
    recovery: &GapRecovery,
    budget: TimeoutBudget,
    abort: &hio_sync::AbortToken,
  ) -> StdResult<RecoveryReport, UsageError> {
    let mut store = TiKvUsageStore::new(self.control_client().clone())
      .with_engine(EngineKind::Valkey, self.backend.client().clone());
    for (kind, client) in &self.usage_engine_li {
      store = store.with_engine(*kind, client.clone());
    }
    if engine != EngineKind::Valkey && !self.usage_engine_li.iter().any(|(kind, _)| *kind == engine)
    {
      return Err(UsageError::MissingTarget(UsageTarget::Engine(engine)));
    }
    store.recover_gap(recovery, budget, abort).await
  }
}
