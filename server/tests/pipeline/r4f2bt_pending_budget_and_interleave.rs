//! Budget-break pending preservation and replay interleaving over the loopback
//! transport.
//!
//! Two boundary contracts of the pipeline batch loop:
//!
//! 1. A batch that fills the squash frame budget while an absorbed run rolls
//!    back (`replied = 0`) hands the whole run to the replay queue. The budget
//!    break must not fire before that queue has drained, otherwise every
//!    queued frame is dropped unanswered and the peer waits forever.
//! 2. While replay frames wait, the loop must not claim a new run off the wire
//!    buffer: the absorbed run would answer frames that were pipelined after
//!    the queued ones ahead of them, so the reply order would drift from the
//!    request order.

use hio::{current_net_core, tcp::TcpStream};

use super::fault::{GetFault, read_reply, spawn_server};
use crate::support::{command::encode_str, peer::send};

/// Frame budget of one batch, mirroring the crate-internal squash cap.
const BUDGET_FRAME: usize = 64;

/// Encodes one bulk-string reply body for `val`.
fn bulk_reply(val: &str) -> Vec<u8> {
  let mut raw = format!("${}\r\n", val.len()).into_bytes();
  raw.extend_from_slice(val.as_bytes());
  raw.extend_from_slice(b"\r\n");
  raw
}

#[hio::test]
async fn a_full_budget_batch_with_a_failed_run_answers_every_frame_in_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed exactly one readable string key per frame of the full batch, so
    // every replay answer carries the value that pins its wire position.
    let key_li: Vec<String> = (0..BUDGET_FRAME)
      .map(|idx| format!("f2bt:full:k{idx}"))
      .collect();
    let mut seed = Vec::new();
    for (idx, key) in key_li.iter().enumerate() {
      seed.extend_from_slice(encode_str(&["SET", key, &format!("v{idx}")]).as_slice());
    }
    send(&mut io, &seed).await.expect("seed pipeline");
    for _ in 0..BUDGET_FRAME {
      let raw = read_reply(&mut io, &mut buf).await;
      assert_eq!(raw, b"+OK\r\n", "seed drift: {:?}", raw);
    }

    // One write carries exactly the frame budget of the batch, so the absorbed
    // run fills the budget and its failed multi-row read rolls the whole run
    // back with `replied = 0`. Every frame must still answer in wire order
    // through the dispatcher instead of being dropped at the budget break.
    fault.arm(GetFault::MultiRow);
    let mut pipeline = Vec::new();
    for key in &key_li {
      pipeline.extend_from_slice(encode_str(&["GET", key]).as_slice());
    }
    send(&mut io, &pipeline).await.expect("full pipeline");

    for (idx, key) in key_li.iter().enumerate() {
      let expect = bulk_reply(&format!("v{idx}"));
      let raw = read_reply(&mut io, &mut buf).await;
      assert_eq!(raw, expect, "frame {idx} ({key}) drifted out of wire order");
    }
    fault.assert_consumed();

    // The connection must stay alive and aligned, not park with a truncated
    // reply stream.
    send(&mut io, &encode_str(&["PING"])).await.expect("ping");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
  }
  handle.stop.trigger();
}

#[hio::test]
async fn a_terminated_run_replays_the_buffered_follower_in_wire_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed the two read keys and the trailing read key; the mid-pipeline write
    // target stays unset so the SET itself proves the replay kept its
    // semantics.
    for (key, val) in [
      ("f2bt:mix:a", "wa"),
      ("f2bt:mix:b", "wb"),
      ("f2bt:mix:d", "wd"),
    ] {
      send(&mut io, &encode_str(&["SET", key, val]))
        .await
        .expect("seed");
      read_reply(&mut io, &mut buf).await;
    }

    // One write: two `GET` frames, then the run-terminating `SET`, then one
    // more `GET` that stays in the wire buffer behind the terminator. The
    // failed run rolls back into the replay queue, and the queue must drain
    // before any frame pulled from the wire buffer may answer.
    fault.arm(GetFault::MultiRow);
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_str(&["GET", "f2bt:mix:a"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "f2bt:mix:b"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["SET", "f2bt:mix:c", "wc"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "f2bt:mix:d"]).as_slice());
    send(&mut io, &pipeline).await.expect("mixed pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, bulk_reply("wa"), "the leading frame must answer first");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw,
      bulk_reply("wb"),
      "the queued follower must answer before the buffered one"
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "the SET must answer as a SET: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw,
      bulk_reply("wd"),
      "the buffered follower must answer last: {:?}",
      raw
    );
    fault.assert_consumed();

    // The replayed SET kept its write semantics.
    send(&mut io, &encode_str(&["GET", "f2bt:mix:c"]))
      .await
      .expect("verify");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, bulk_reply("wc"), "the replayed SET must persist");

    send(&mut io, &encode_str(&["PING"])).await.expect("ping");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
  }
  handle.stop.trigger();
}
