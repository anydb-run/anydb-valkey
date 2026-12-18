//! Valkey pipeline integration tests.

#[path = "../support/fault.rs"]
pub mod fault;
mod r4f2b_cmd_table_dispatch;
mod r4f2b_idle_slot;
mod r4f2b_pipeline_read_batch;
mod r4f2br_pipeline_batch_gate;
mod r4f2bs_replay_full_answer;
mod r4f2bt_pending_budget_and_interleave;
mod r7a3c_pipeline_ownership;
mod r7d8;
mod r7d8b_multi_exec_error;
mod r7v13_cpu_meter_batch;
mod r7v15_write_pipeline_and_read_squash;
mod r7v16_multi_exec_batch;
#[path = "../support/mod.rs"]
pub mod support;
mod txn_distributed;
mod txn_suite;
