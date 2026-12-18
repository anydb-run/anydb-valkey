//! Pure confirmation rules shared by usage readers and server-side dispatch.

/// One database confirmation manifest as seen by a reader.
#[derive(Clone, Copy, Debug)]
pub struct ManifestView<'a> {
  pub name: &'a str,
  pub as_of_ms: Option<u64>,
  pub user_li: &'a [u64],
}

/// One user detail snapshot as seen by a reader.
#[derive(Clone, Copy, Debug)]
pub struct DetailView {
  pub as_of_ms: Option<u64>,
}

/// Result of checking one requested usage view against its manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum View {
  /// No manifest exists for the requested resource.
  Missing,
  /// The database is registered but its first snapshot is not confirmed.
  Pending,
  /// The confirmed view with the manifest cutoff in milliseconds.
  Confirmed(u64),
  /// The detail exists but does not match the confirmed manifest.
  Conflict,
  /// The manifest itself cannot be trusted as a confirmation basis.
  Invalid,
}

fn manifest_ok(manifest: &ManifestView<'_>) -> bool {
  if manifest.name.is_empty() || manifest.user_li.windows(2).any(|pair| pair[0] >= pair[1]) {
    return false;
  }
  match manifest.as_of_ms {
    None => manifest.user_li.is_empty(),
    Some(0) => false,
    Some(_) => !manifest.user_li.is_empty(),
  }
}

/// Whether a user participates in a confirmed manifest.
#[must_use]
pub fn user_listed(manifest: &ManifestView<'_>, user: u64) -> bool {
  manifest.user_li.binary_search(&user).is_ok()
}

/// Resolve a whole-database view from its manifest.
#[must_use]
pub fn resolve_total(manifest: Option<ManifestView<'_>>) -> View {
  let Some(manifest) = manifest else {
    return View::Missing;
  };
  if !manifest_ok(&manifest) {
    return View::Invalid;
  }
  match manifest.as_of_ms {
    None => View::Pending,
    Some(as_of) => View::Confirmed(as_of),
  }
}

/// Resolve one user view. A listed detail may reuse an older cutoff, but it
/// must exist and never exceed the manifest.
#[must_use]
pub fn resolve_user(
  manifest: Option<ManifestView<'_>>,
  user: u64,
  detail: Option<DetailView>,
) -> View {
  let Some(manifest) = manifest else {
    return View::Missing;
  };
  if !manifest_ok(&manifest) {
    return View::Invalid;
  }
  let Some(watermark) = manifest.as_of_ms else {
    return View::Pending;
  };
  if !user_listed(&manifest, user) {
    return View::Missing;
  }
  let Some(detail) = detail else {
    return View::Conflict;
  };
  let Some(detail_as_of) = detail.as_of_ms else {
    return View::Conflict;
  };
  if detail_as_of == 0 || detail_as_of > watermark {
    return View::Conflict;
  }
  View::Confirmed(watermark)
}

/// Parsed address of one controlled usage view key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UsageAddr {
  pub org: u64,
  pub month: u32,
  pub user: Option<u64>,
}

/// Parse a canonical usage key. Any other physical key is rejected.
#[must_use]
pub fn parse_usage_key(key: &str) -> Option<UsageAddr> {
  let rest = key.strip_prefix("usage:")?;
  let mut part_li = rest.split(':');
  let org = part_li.next()?.parse::<u64>().ok()?;
  let month = part_li.next()?.parse::<u32>().ok()?;
  let user = match (part_li.next(), part_li.next(), part_li.next()) {
    (None, None, None) => None,
    (Some("user"), Some(raw), None) => Some(raw.parse::<u64>().ok()?),
    _ => return None,
  };
  if crate::usage_key(org, month, user).as_deref() != Some(key) {
    return None;
  }
  Some(UsageAddr { org, month, user })
}
