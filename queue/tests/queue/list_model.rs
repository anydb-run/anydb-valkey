use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};

use super::support::{block_on, setup_with};

fn setup(promote_cnt: u64) -> ValkeyQueue<MockTiKvClient> {
  let cfg = QueueCfg {
    autoid_promote_append_cnt: promote_cnt,
    ..QueueCfg::default()
  };
  setup_with(cfg).0
}

struct Rng(u64);

impl Rng {
  fn next(&mut self) -> u64 {
    self.0 = self
      .0
      .wrapping_mul(6_364_136_223_846_793_005)
      .wrapping_add(1);
    self.0 >> 33
  }

  fn range(&mut self, max: u64) -> u64 {
    self.next() % max
  }
}

fn run_model(promote_cnt: u64) {
  let queue = setup(promote_cnt);
  let mut rng = Rng(7);
  let mut model: Vec<Vec<u8>> = Vec::new();
  let mut seq = 0_u64;
  for step in 0..400 {
    match rng.range(5) {
      0 => {
        let cnt = rng.range(5) + 1;
        let mut added = Vec::new();
        for _ in 0..cnt {
          seq += 1;
          let item = format!("i{seq}").into_bytes();
          added.push(item.clone());
          model.push(item);
        }
        let len = block_on(queue.rpush(b"l", &added)).unwrap();
        assert_eq!(len, model.len() as u64, "rpush step {step}");
      }
      1 => {
        let cnt = rng.range(5) + 1;
        let mut added = Vec::new();
        for _ in 0..cnt {
          seq += 1;
          added.push(format!("i{seq}").into_bytes());
        }
        for item in &added {
          model.insert(0, item.clone());
        }
        let len = block_on(queue.lpush(b"l", &added)).unwrap();
        assert_eq!(len, model.len() as u64, "lpush step {step}");
      }
      2 => {
        let cnt = rng.range(3) + 1;
        let take = cnt.min(model.len() as u64) as usize;
        let expected: Vec<Vec<u8>> = model.drain(..take).collect();
        assert_eq!(
          block_on(queue.lpop(b"l", cnt)).unwrap(),
          expected,
          "lpop step {step}"
        );
      }
      3 => {
        let cnt = rng.range(3) + 1;
        let take = cnt.min(model.len() as u64) as usize;
        let split = model.len() - take;
        let mut expected: Vec<Vec<u8>> = model.split_off(split);
        expected.reverse();
        assert_eq!(
          block_on(queue.rpop(b"l", cnt)).unwrap(),
          expected,
          "rpop step {step}"
        );
      }
      _ => {
        if !model.is_empty() {
          let idx = rng.range(model.len() as u64) as usize;
          let value = format!("s{seq}").into_bytes();
          block_on(queue.lset(b"l", idx as i64, &value)).unwrap();
          model[idx] = value;
        }
      }
    }
    let actual = block_on(queue.lrange(b"l", 0, -1)).unwrap();
    assert_eq!(actual, model, "range after step {step}");
    assert_eq!(
      block_on(queue.llen(b"l")).unwrap(),
      model.len() as u64,
      "len after step {step}"
    );
  }
}

#[test]
fn chunked_list_matches_a_memory_model() {
  run_model(10_000);
}

#[test]
fn autoid_list_matches_a_memory_model() {
  run_model(8);
}
