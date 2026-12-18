//! Shared mock cluster helpers for the multi-peer Valkey suites.

use std::rc::Rc;

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::TiKvOrgStore;
use anydb_valkey_server::{NoopWake, ValkeyAuthPlane, ValkeyBackend, ValkeyOrgStore, ValkeyServer};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};

/// Keyspace name every shared fixture adds to its fresh cluster.
const KEYSPACE_NAME: &str = "valkey";

/// Builds a fresh in-memory cluster holding the shared Valkey keyspace.
#[must_use]
pub fn new_cluster() -> MockCluster {
  let cluster = MockCluster::new();
  cluster.add_keyspace(KEYSPACE_NAME);
  cluster
}

/// Identifier of the shared Valkey keyspace.
#[must_use]
fn keyspace_id(cluster: &MockCluster) -> KeyspaceId {
  cluster
    .codec(KEYSPACE_NAME)
    .expect("shared valkey keyspace")
    .id()
}

/// Builds one data client over `cluster`.
#[must_use]
pub fn data_client(cluster: &MockCluster, prefix: &str) -> MockTiKvClient {
  MockTiKvClient::new(
    cluster.clone(),
    KeyspaceCodec::new(keyspace_id(cluster), prefix),
  )
}

/// Builds the org control-plane store over `cluster`.
#[must_use]
pub fn org_store(cluster: &MockCluster, prefix: &str) -> ValkeyOrgStore<MockTiKvClient> {
  TiKvOrgStore::new(MockTiKvClient::new(
    cluster.clone(),
    KeyspaceCodec::new(keyspace_id(cluster), prefix),
  ))
}

/// Builds a server over `auth` bound to the shared data keyspace.
#[must_use]
pub fn attach(
  cluster: &MockCluster,
  auth: Rc<ValkeyAuthPlane<MockTiKvClient>>,
  prefix: &str,
) -> ValkeyServer<MockTiKvClient, NoopWake, MockCluster> {
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    MockTiKvClient::new(
      cluster.clone(),
      KeyspaceCodec::new(keyspace_id(cluster), prefix),
    ),
    ValkeyKeyspace::new(keyspace_id(cluster), prefix),
    STRING_CHUNK_BYTES,
    cluster.clone(),
  ));
  ValkeyServer::with_backend(auth, backend)
}
