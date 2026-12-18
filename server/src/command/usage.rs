use super::*;

impl ValkeySession {
  /// Snapshots the scope a command starts under.
  pub(crate) fn usage_scope(&mut self) -> UsageScope {
    let now = now_ms();
    if self.usage.window_start_ms / HOUR_MS != now / HOUR_MS {
      if self.usage.is_zero() {
        self.usage.window_start_ms = now;
      } else if self.usage_sink.is_some() {
        self.flush_usage();
      }
    }
    UsageScope {
      org_id: self.usage.org_id,
      db_id: self.usage.db_id,
      role_id: self.usage.role_id,
      user_id: self.usage.user_id,
      window_start_ms: self.usage.window_start_ms,
      cpu_remainder_ns: self.cpu_remainder_ns,
    }
  }

  /// Charges one finished command to the scope it started under.
  pub(crate) fn charge_command(&mut self, scope: UsageScope, usage: CommandUsage) {
    let cpu_ns = usage
      .cpu_ns
      .saturating_add(u64::from(scope.cpu_remainder_ns));
    // A flushed ledger starts a new window, so the finished command still
    // settles against the window it began in.
    let same_scope = (
      self.usage.org_id,
      self.usage.db_id,
      self.usage.role_id,
      self.usage.user_id,
      self.usage.window_start_ms,
    ) == (
      scope.org_id,
      scope.db_id,
      scope.role_id,
      scope.user_id,
      scope.window_start_ms,
    );
    if same_scope {
      self.usage.cpu_ns = self.usage.cpu_ns.saturating_add(usage.cpu_ns);
      self.cpu_remainder_ns = (cpu_ns % 1000) as u16;
      self.add_usage(usage.net_byte, usage.read_op, usage.write_op, cpu_ns / 1000);
      return;
    }
    // A command that switched login or database settles against the ledger it
    // started on instead of the newly selected identity.
    let mut slice = UsageSlice::new(
      EngineKind::Valkey,
      self.node_id,
      OrgId::new(scope.org_id),
      DatabaseId::new(scope.db_id),
      RoleId::new(scope.role_id),
    );
    slice.window_start_ms = scope.window_start_ms;
    slice.user_id = scope.user_id;
    slice.cpu_ns = usage.cpu_ns;
    slice.net_byte_cnt = usage.net_byte;
    slice.read_op_cnt = usage.read_op;
    slice.write_op_cnt = usage.write_op;
    slice.sql_cpu_us = cpu_ns / 1000;
    self.record_usage_slice(slice);
  }
}
