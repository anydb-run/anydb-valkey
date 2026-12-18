//! Static module registration of the Valkey engine.

use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi;
use anydb_valkey_proto::DEFAULT_PORT;
use anydb_valkey_repl::{ValkeyReplSink, ValkeyReplSource};

use crate::{auth::ValkeyAuth, server::ValkeyServer};

/// Default listener port of the Valkey module.
pub const LISTEN_PORT: u16 = DEFAULT_PORT;

/// Statically registered Valkey module.
#[derive(Debug, Clone, Copy, Default)]
pub struct ValkeyModule;

impl EngineModuleSpi for ValkeyModule {
  const KIND: EngineKind = EngineKind::Valkey;
  type Auth = ValkeyAuth;
  type ReplSource = ValkeyReplSource;
  type ReplSink = ValkeyReplSink;
  type Server = ValkeyServer;
}
