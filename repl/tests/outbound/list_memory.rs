//! Memory-bound regressions for the incremental list projection state.

use anydb_base::EngineKind;
use anydb_valkey_queue::encode_i64;
use anydb_valkey_store::{LIST_ENC_CHUNKED, ValkeyType};

use crate::support::{
  batch, body_meta, cmd, data_key, decode_command_li, delete, encoder, list_chunk, list_dir_key,
  meta_key_of, put, put_with_old,
};

fn ordered_row(version: u64, seq: i64) -> Vec<u8> {
  data_key(version, &encode_i64(seq))
}

#[test]
fn tracked_list_byte_cnt_stays_bounded_to_one_shared_content_copy() {
  let mut encoder = encoder();
  let key = meta_key_of(b"mem");
  let dir = list_dir_key(41);
  let chunk_cnt = 32_usize;
  let item_cnt = 8_usize;
  let item_len = 512_usize;
  let mut initial = vec![
    (
      key.clone(),
      body_meta(ValkeyType::List, 41, LIST_ENC_CHUNKED, 256, vec![0]),
    ),
    (dir.clone(), b"build".to_vec()),
  ];
  for chunk_idx in 0..chunk_cnt {
    let mut chunk_item = Vec::new();
    for _ in 0..item_cnt {
      chunk_item.push(vec![b'a'; item_len]);
    }
    let raw = list_chunk(&chunk_item.iter().map(Vec::as_slice).collect::<Vec<_>>());
    initial.push((ordered_row(41, i64::try_from(chunk_idx).unwrap()), raw));
  }
  let mutation_li: Vec<_> = initial
    .iter()
    .map(|(row_key, value)| put(row_key, value))
    .collect();
  encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  let content_byte_cnt = chunk_cnt * item_cnt * item_len;
  assert_eq!(encoder.tracked_list_byte_cnt(), content_byte_cnt);

  // An interior edit rebuilds from the shared chunks without keeping a second
  // full copy of the list content in the encoder state.
  let old_chunk = vec![b'a'; item_len];
  let mut old_item_li = vec![old_chunk.clone(); item_cnt];
  old_item_li[3] = b"old3".to_vec();
  let mut new_item_li = old_item_li.clone();
  new_item_li[3] = b"new3".to_vec();
  let old_raw = list_chunk(&old_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
  let new_raw = list_chunk(&new_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
  let payload = encode_i64(5);
  let row = data_key(41, &payload);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&dir, b"edit"), put_with_old(&row, &new_raw, &old_raw)],
    ))
    .unwrap()
    .unwrap();
  let expect_byte_cnt = content_byte_cnt - item_len + 4;
  assert_eq!(encoder.tracked_list_byte_cnt(), expect_byte_cnt);
  let command_li = decode_command_li(&frame.bytes);
  assert_eq!(command_li[0], cmd(&[b"DEL", b"mem"]));
  let mut replayed = Vec::new();
  for command in command_li.iter().skip(1) {
    assert_eq!(command[0], b"RPUSH");
    replayed.extend(command.iter().skip(2).cloned());
  }
  assert_eq!(replayed.len(), chunk_cnt * item_cnt);
  assert_eq!(replayed[5 * item_cnt + 3], b"new3".to_vec());

  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[delete(&key)]))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"DEL", b"mem"])]
  );
  assert_eq!(encoder.tracked_list_byte_cnt(), 0);
}
