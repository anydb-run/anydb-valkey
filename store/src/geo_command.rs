//! `GEOADD`, `GEODIST`, `GEOPOS` and `GEOHASH` over sorted-set storage.
//!
//! A geo index is a regular sorted set whose scores are 52-bit geohashes, so
//! `ZSCORE`, `ZREM` and `ZCARD` keep working on the same container. Decoding a
//! score outside the 52-bit range yields a null reply instead of an error,
//! which keeps plain sorted sets readable through the spatial commands.

use core::result::Result as CoreResult;

use anydb_kv::KvClient;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyStore,
  geo::{
    GeoAddCfg, GeoItem, GeoPos, GeoUnit, geo_decode, geo_distance_meter, geo_encode,
    geo_hash_string,
  },
  store::View,
  zset::{ZAddCfg, ZItem, zset_inline_decode, zset_is_inline},
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `GEOADD`: inserts or updates geospatial members.
  pub async fn geoadd(&self, key: &[u8], item_li: &[GeoItem], cfg: GeoAddCfg) -> Result<u64> {
    self.geoadd_with_hook(key, item_li, cfg, &NoHook).await
  }

  /// `GEOADD` with a secondary-index hook running in the same transaction.
  pub async fn geoadd_with_hook<H, E>(
    &self,
    key: &[u8],
    item_li: &[GeoItem],
    cfg: GeoAddCfg,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if cfg.nx && cfg.xx {
      return Err(Error::BadOption.into());
    }
    let mut zset_item_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      let score = geo_encode(item.lon, item.lat)?;
      zset_item_li.push(ZItem::new(score as f64, item.member.clone()));
    }
    let zadd_cfg = ZAddCfg {
      nx: cfg.nx,
      xx: cfg.xx,
      ch: cfg.ch,
      ..ZAddCfg::default()
    };
    let outcome = self
      .zadd_with_hook::<H, E>(key, &zset_item_li, zadd_cfg, hook)
      .await?;
    Ok(if cfg.ch {
      outcome.added + outcome.changed
    } else {
      outcome.added
    })
  }

  /// `GEODIST`: distance between two members in the requested unit.
  pub async fn geodist(
    &self,
    key: &[u8],
    first: &[u8],
    second: &[u8],
    unit: GeoUnit,
  ) -> Result<Option<f64>> {
    let member_li = [first.to_vec(), second.to_vec()];
    let score_li = self.geo_score_li(key, &member_li).await?;
    let (Some(first_score), Some(second_score)) = (
      score_li.first().copied().flatten(),
      score_li.get(1).copied().flatten(),
    ) else {
      return Ok(None);
    };
    let (Some(first_pos), Some(second_pos)) = (geo_decode(first_score), geo_decode(second_score))
    else {
      return Ok(None);
    };
    Ok(Some(unit.convert_meter(geo_distance_meter(
      first_pos.lon,
      first_pos.lat,
      second_pos.lon,
      second_pos.lat,
    ))))
  }

  /// `GEOPOS`: decoded position of every requested member.
  pub async fn geopos(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<Vec<Option<GeoPos>>> {
    let score_li = self.geo_score_li(key, member_li).await?;
    Ok(
      score_li
        .into_iter()
        .map(|score| score.and_then(geo_decode))
        .collect(),
    )
  }

  /// `GEOHASH`: standard 11-character geohash of every requested member.
  pub async fn geohash(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<Vec<Option<String>>> {
    let score_li = self.geo_score_li(key, member_li).await?;
    Ok(
      score_li
        .into_iter()
        .map(|score| score.and_then(geo_hash_string))
        .collect(),
    )
  }

  /// Reads the raw scores of a batch of sorted-set members.
  pub(crate) async fn geo_score_li(
    &self,
    key: &[u8],
    member_li: &[Vec<u8>],
  ) -> Result<Vec<Option<f64>>> {
    if member_li.is_empty() {
      return Ok(Vec::new());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.zset_load_view(&view, key, &mut mutation_li).await?;
    let out = match &meta {
      None => vec![None; member_li.len()],
      Some(meta) if zset_is_inline(meta) => {
        let item_li = zset_inline_decode(&meta.ext_header)?;
        member_li
          .iter()
          .map(|member| {
            item_li
              .iter()
              .find(|item| item.member == *member)
              .map(|item| item.score)
          })
          .collect()
      }
      Some(meta) => self.zset_score_li(&view, meta.version, member_li).await?,
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }
}
