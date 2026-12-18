//! Outbound CDC projector: metadata, inline values and chunked containers.

mod bitmap_stream;
mod chunk;
mod expire_order;
mod list_memory;
mod list_review;
mod metadata;
mod projection;
mod r5v7_review;
mod r5v7_seed;
mod set_stream;
mod slice_boundary;
mod slice_hardening;
mod slice_review;
mod slice_txn;
mod stream_trim;
mod support;
