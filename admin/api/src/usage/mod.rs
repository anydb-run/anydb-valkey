//! Read models published by the trusted ledger, never additive billing events.
mod listing;
mod model;
mod publish;
mod reader;
#[cfg(test)]
mod tests;

pub use listing::{Entry, Listing, ListingSource, SnapshotVersion, Status};
pub use model::{Database, GapStatus, Query, ResourceId, Scope, Usage, Version};
pub(crate) use model::{check_as_of_month, confirmed_version};
pub(crate) use publish::replace;
pub use publish::{UsageExt, VerifiedDb};
pub use reader::Reader;

/// Maximum number of point reads in one pipeline round trip.
pub const BATCH: usize = 64;
