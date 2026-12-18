//! Storage-rollback replay over the loopback transport.
//!
//! One absorbed `GET` run whose storage round trip fails must stage no reply
//! and hand the whole run back to the caller. The caller must then replay
//! every frame through the dispatcher, so each frame answers exactly once in
//! wire order — including the leading frame, which a rollback replay that
//! popped it aside used to drop from a multi-frame run.
//!
//! Two trigger surfaces are reachable through the wire: a failed `mget` of
//! the absorbed run and a failed `ensure_db` map resolution before the run
//! opens a store. An `open` failure stays unreachable through a logged-in
//! session, because the store constructor rejects only the zero org and
//! the batcher never claims that org.

use hio::{current_net_core, tcp::TcpStream};

use super::fault::{GetFault, read_reply, spawn_server};
use crate::support::{command::encode_str, peer::send};

#[hio::test]
async fn a_failed_batch_mget_replays_every_frame_in_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed two readable string keys so the replay answers carry distinct
    // values that pin the wire order of the frames.
    send(&mut io, &encode_str(&["SET", "f2bs:k1", "v1"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_str(&["SET", "f2bs:k2", "v2"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;

    // The absorbed run reads both metadata rows in one multi-row `get`, so
    // the whole run rolls back with no reply and every frame must replay
    // through the dispatcher.
    fault.arm(GetFault::MultiRow);
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_str(&["GET", "f2bs:k1"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "f2bs:k2"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["PING"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv1\r\n",
      "the leading frame must answer first: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv2\r\n",
      "the follower must answer in wire order: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
    fault.assert_consumed();
  }
  handle.stop.trigger();
}

#[hio::test]
async fn a_failed_batch_db_resolution_replays_every_frame_in_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // On a cold core the run resolves the database map first, so failing the
    // first read rejects `ensure_db` for the whole run before any store opens
    // and every frame must replay through the dispatcher.
    fault.arm(GetFault::Any);
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_str(&["GET", "f2bs:cold:1"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "f2bs:cold:2"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["PING"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$-1\r\n",
      "the leading frame must answer first: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"$-1\r\n", "the follower must answer next: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
    fault.assert_consumed();
  }
  handle.stop.trigger();
}
