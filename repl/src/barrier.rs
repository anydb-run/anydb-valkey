//! PD 9 GC barrier lifecycle pinned while a snapshot streams.

use anydb_base::{EngineKind, KeyspaceSlot, Tso};
use anydb_cdc::SafePointRegistration;
use anydb_kv::GcPd;
use anydb_valkey_store::ValkeyKeyspace;

use crate::error::{Error, Result};

/// Lifecycle of one snapshot barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarrierState {
  /// Built but not yet installed.
  Idle,
  /// Installed and protecting the snapshot watermark.
  Pinned,
  /// Removed after the snapshot finished or the replica disconnected.
  Released,
}

/// PD 9 GC barrier held for the lifetime of one RDB snapshot transfer.
///
/// The registration is namespaced by keyspace, slot and compute-node nonce, so
/// two subscribers of the same keyspace never overwrite each other. Every
/// lifecycle step drives the real [`GcPd`] through that registration instead of
/// only tracking a local state: [`Self::pin_pd`] installs the barrier,
/// [`Self::advance_pd`] raises its watermark and [`Self::release_pd`] deletes
/// it after the snapshot finished or the replica disconnected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotBarrier {
  registration: SafePointRegistration,
  pinned_ts: Tso,
  state: BarrierState,
}

impl SnapshotBarrier {
  /// Builds an idle barrier for one Valkey keyspace slot.
  ///
  /// # Errors
  ///
  /// Rejects a zero watermark, because PD 9 refuses a zero GC barrier.
  pub fn new(
    keyspace: &ValkeyKeyspace,
    slot_id: u64,
    node_nonce: u64,
    pinned_ts: Tso,
  ) -> Result<Self> {
    let registration = SafePointRegistration::new(
      keyspace.codec(),
      KeyspaceSlot::Engine(EngineKind::Valkey),
      slot_id,
      node_nonce,
    );
    Self::from_registration(registration, pinned_ts)
  }

  /// Builds an idle barrier around a registration created by the caller.
  ///
  /// # Errors
  ///
  /// Rejects a zero watermark and a registration for a non-Valkey slot.
  pub fn from_registration(registration: SafePointRegistration, pinned_ts: Tso) -> Result<Self> {
    if pinned_ts == Tso::ZERO {
      return Err(Error::Barrier("snapshot safe point must be positive"));
    }
    if registration.engine() != Some(EngineKind::Valkey) {
      return Err(Error::Barrier("snapshot barrier is not valkey scoped"));
    }
    Ok(Self {
      registration,
      pinned_ts,
      state: BarrierState::Idle,
    })
  }

  /// Installs the barrier at the snapshot watermark on PD with default TTL.
  ///
  /// Returns the timestamp PD recorded for the barrier.
  ///
  /// # Errors
  ///
  /// Rejects a second install of the same barrier and forwards a PD failure.
  pub async fn pin_pd<P: GcPd>(&mut self, pd: &P) -> Result<Tso> {
    if self.state != BarrierState::Idle {
      return Err(Error::Barrier("snapshot barrier is already armed"));
    }
    let armed = self.registration.arm_default(pd, self.pinned_ts).await?;
    self.state = BarrierState::Pinned;
    Ok(armed)
  }

  /// Installs the barrier at the snapshot watermark on PD with an explicit TTL.
  ///
  /// # Errors
  ///
  /// Rejects a second install of the same barrier and forwards a PD failure.
  pub async fn pin_pd_with_ttl<P: GcPd>(&mut self, pd: &P, ttl_s: i64) -> Result<Tso> {
    if self.state != BarrierState::Idle {
      return Err(Error::Barrier("snapshot barrier is already armed"));
    }
    let armed = self.registration.arm(pd, self.pinned_ts, ttl_s).await?;
    self.state = BarrierState::Pinned;
    Ok(armed)
  }

  /// Renews the active PD barrier lease at its current watermark with `ttl_s`.
  ///
  /// # Errors
  ///
  /// Rejects an unarmed barrier and forwards a PD renewal failure.
  pub async fn renew_pd_with_ttl<P: GcPd>(&mut self, pd: &P, ttl_s: i64) -> Result<Tso> {
    if self.state != BarrierState::Pinned {
      return Err(Error::Barrier("snapshot barrier is not armed"));
    }
    self
      .registration
      .arm(pd, self.pinned_ts, ttl_s)
      .await
      .map_err(Error::from)
  }

  /// Renews the active PD barrier lease with the default TTL.
  ///
  /// # Errors
  ///
  /// Rejects an unarmed barrier and forwards a PD renewal failure.
  pub async fn renew_pd<P: GcPd>(&mut self, pd: &P) -> Result<Tso> {
    if self.state != BarrierState::Pinned {
      return Err(Error::Barrier("snapshot barrier is not armed"));
    }
    self
      .registration
      .arm_default(pd, self.pinned_ts)
      .await
      .map_err(Error::from)
  }

  /// Raises the protected watermark on PD while the snapshot still trails.
  ///
  /// Returns the timestamp PD recorded for the renewed barrier.
  ///
  /// # Errors
  ///
  /// Rejects a watermark below the current one, which would regress the PD 9
  /// barrier, a zero watermark and an unarmed barrier, and forwards a PD
  /// failure.
  pub async fn advance_pd<P: GcPd>(&mut self, pd: &P, ts: Tso) -> Result<Tso> {
    if self.state != BarrierState::Pinned {
      return Err(Error::Barrier("snapshot barrier is not armed"));
    }
    if ts == Tso::ZERO {
      return Err(Error::Barrier("snapshot safe point must be positive"));
    }
    if ts < self.pinned_ts {
      return Err(Error::Barrier("snapshot safe point would regress"));
    }
    let armed = self.registration.arm_default(pd, ts).await?;
    self.pinned_ts = ts;
    Ok(armed)
  }

  /// Deletes the PD barrier after a completed transfer.
  ///
  /// Returns the lowest barrier timestamp still installed on the keyspace.
  ///
  /// # Errors
  ///
  /// Rejects a release of a barrier that was never pinned and forwards a PD
  /// failure.
  pub async fn release_pd<P: GcPd>(&mut self, pd: &P) -> Result<Tso> {
    match self.state {
      BarrierState::Pinned | BarrierState::Released => {
        let floor = self.registration.release(pd).await?;
        self.state = BarrierState::Released;
        Ok(floor)
      }
      BarrierState::Idle => Err(Error::Barrier("snapshot barrier is not armed")),
    }
  }

  /// Releases the barrier when a replica disconnects mid-transfer.
  ///
  /// # Errors
  ///
  /// Forwards [`Self::release_pd`].
  pub async fn cancel_pd<P: GcPd>(&mut self, pd: &P) -> Result<Tso> {
    self.release_pd(pd).await
  }

  /// Validated PD registration.
  #[inline]
  #[must_use]
  pub const fn registration(&self) -> &SafePointRegistration {
    &self.registration
  }

  /// Safe point the barrier protects.
  #[inline]
  #[must_use]
  pub const fn safe_point(&self) -> Tso {
    self.pinned_ts
  }

  /// Consumes the barrier into its real registration after release.
  #[inline]
  #[must_use]
  pub fn into_registration(self) -> SafePointRegistration {
    self.registration
  }

  /// Current lifecycle state.
  #[inline]
  #[must_use]
  pub const fn state(&self) -> BarrierState {
    self.state
  }

  /// Watermark currently protected by the barrier.
  #[inline]
  #[must_use]
  pub const fn pinned_ts(&self) -> Tso {
    self.pinned_ts
  }

  /// Whether the barrier is installed.
  #[inline]
  #[must_use]
  pub const fn is_pinned(&self) -> bool {
    matches!(self.state, BarrierState::Pinned)
  }
}
