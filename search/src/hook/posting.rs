use super::*;

/// One schema field bound to its posting key space and document node.
#[derive(Clone, Copy)]
struct FieldCtx<'a> {
  field_id: u32,
  spec: &'a FieldSpec,
  handle: &'a Handle,
  node_id: u64,
  budget: TimeoutBudget,
}

/// Per-field difference updates of one stored document.
impl SearchIndex {
  /// Replaces one stored document in place using per-field differences.
  ///
  /// The node and both key mappings stay alive, so unchanged fields keep all
  /// posting rows, HNSW graph state and merge queue entries untouched.
  pub(crate) async fn update_document<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    old: &StoredDoc,
    node_id: u64,
    doc: &Document,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let new_doc = StoredDoc {
      doc_id: doc.doc_id,
      key: doc.key.clone(),
      field_map: doc.field_map.clone(),
    };
    let handle = Handle::Common(doc.key.to_vec());
    for (field_id, spec) in self.schema().field_li.iter().enumerate() {
      cpu::checkpoint()?;
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      let old_val = old.field_map.get(&spec.name);
      let new_val = doc.field_map.get(&spec.name);
      if old_val == new_val {
        if let Some(value) = new_val {
          check_field_type(spec, value)?;
        }
        continue;
      }
      let ctx = FieldCtx {
        field_id,
        spec,
        handle: &handle,
        node_id,
        budget,
      };
      if old_val.is_some_and(|value| matches!(value, FieldValue::Vector(_)))
        && let Some(value @ FieldValue::Vector(_)) = new_val
        && matches!(spec.kind, FieldKind::Vector { .. })
      {
        // The changed vector updates its existing row and HNSW node in place:
        // no tombstone is staged and the node is queued once for the merge.
        self.write_field(txn, ctx, value, true).await?;
        continue;
      }
      if matches!(spec.kind, FieldKind::Text { .. })
        && let Some(value @ FieldValue::Text(_)) = new_val
      {
        // The GIN insert tombstones the old text postings and stages the new
        // live postings at one transaction timestamp, so a shared lexeme stays.
        // The sort column key embeds the value, so the old row is removed
        // explicitly before the replacement row is written.
        if spec.sortable
          && let Some(old_value) = old_val
        {
          delete_row(self, txn, field_id, old_value, node_id)?;
        }
        self.write_field(txn, ctx, value, false).await?;
        continue;
      }
      if let Some(old_val) = old_val {
        self.remove_field(txn, ctx, Some(old_val)).await?;
      }
      if let Some(new_val) = new_val {
        self.write_field(txn, ctx, new_val, false).await?;
      }
    }
    let raw = new_doc.encode()?;
    txn.put(&self.key().doc_key(self.index_id(), node_id), &raw)?;
    self
      .bump_stat(txn, slice::from_ref(old), Some(&new_doc), budget)
      .await?;
    Ok(())
  }

  /// Writes one schema field posting of `node_id`.
  ///
  /// `reuse_hnsw` keeps the existing level-0 neighbors when a live vector node
  /// is updated in place, so an entry node also stays reachable.
  async fn write_field<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    ctx: FieldCtx<'_>,
    value: &FieldValue,
    reuse_hnsw: bool,
  ) -> Result<()> {
    let FieldCtx {
      field_id,
      spec,
      handle,
      node_id,
      budget,
    } = ctx;
    match (&spec.kind, value) {
      (FieldKind::Text { .. }, FieldValue::Text(text)) => {
        if spec.sortable {
          put_row(self, txn, field_id, value, node_id)?;
        }
        if spec.no_index {
          return Ok(());
        }
        let now_ms = tso_physical_ms(txn.start_ts());
        let scope = self.key().scope();
        let write = GinWriteKey::new(
          GinDocKey::new(scope.org_id, scope.phys_db.database()),
          now_ms,
          budget,
        );
        let gin = self.gin(field_id, spec)?;
        let mut store = TxnGinStore::new(txn);
        gin
          .insert_text(&mut store, &FixedDocAlloc(node_id), write, handle, text)
          .await?;
      }
      (FieldKind::Numeric, FieldValue::Number(number)) => {
        if !number.is_finite() {
          return Err(Error::InvalidNumber(spec.name.clone()));
        }
        if spec.sortable {
          put_row(self, txn, field_id, value, node_id)?;
        }
        if spec.no_index {
          return Ok(());
        }
        let sortable = zset_sortable_encode(norm_float(*number));
        let key = self
          .key()
          .numeric_key(self.index_id(), field_id, sortable, node_id);
        txn.put(&key, &[])?;
      }
      (FieldKind::Tag { .. }, FieldValue::Tag(raw)) => {
        if spec.sortable {
          put_row(self, txn, field_id, value, node_id)?;
        }
        if spec.no_index {
          return Ok(());
        }
        let (separator, case_sensitive) = spec
          .kind
          .tag_cfg()
          .ok_or_else(|| Error::Schema(Box::from("missing tag configuration")))?;
        for tag in raw.split(separator) {
          cpu::checkpoint()?;
          let tag = normalize_tag(tag, case_sensitive);
          if tag.is_empty() {
            continue;
          }
          let key = self
            .key()
            .tag_key(self.index_id(), field_id, tag.as_bytes(), node_id)?;
          txn.put(&key, &[])?;
        }
      }
      (FieldKind::Vector { algo, dim, .. }, FieldValue::Vector(value)) => {
        validate_vector(value, *dim)?;
        match algo {
          VectorAlgo::Flat => {
            txn.put(
              &self.vector_key(field_id, node_id),
              &encode_hnsw_vector(value)?,
            )?;
          }
          VectorAlgo::Hnsw => {
            let mut hnsw = self.hnsw(field_id, spec, txn.client().clone(), 256)?;
            let neighbor_li = if reuse_hnsw {
              self.hnsw_neighbor_li(txn, field_id, node_id).await?
            } else {
              Vec::new()
            };
            hnsw
              .put_node_in_txn(txn, node_id, value, &neighbor_li, budget)
              .await?;
            hnsw.enqueue_in_txn(txn, node_id)?;
          }
        }
      }
      (kind, _) => {
        return Err(Error::FieldType {
          field: spec.name.clone(),
          expected: kind.name(),
        });
      }
    }
    Ok(())
  }

  /// Reads the level-0 HNSW neighbors of one live node inside `txn`.
  async fn hnsw_neighbor_li<B: KvClient + Clone + 'static>(
    &self,
    txn: &TiKvTxn<B>,
    field_id: u32,
    node_id: u64,
  ) -> Result<Vec<u64>> {
    let mut key = self.vector_prefix(field_id);
    key.push(ADJACENCY_TAG);
    key.push(0);
    key.extend_from_slice(&KvHnsw::scatter(node_id).to_be_bytes());
    match txn.get(&key).await? {
      Some(raw) => Ok(decode_adjacency(&raw)?),
      None => Ok(Vec::new()),
    }
  }

  /// Removes one schema field posting owned by `node_id`.
  async fn remove_field<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    ctx: FieldCtx<'_>,
    old_value: Option<&FieldValue>,
  ) -> Result<()> {
    let FieldCtx {
      field_id,
      spec,
      handle,
      node_id,
      budget,
    } = ctx;
    match &spec.kind {
      FieldKind::Text { .. } => {
        let Some(old_value) = old_value else {
          return Ok(());
        };
        if spec.sortable {
          delete_row(self, txn, field_id, old_value, node_id)?;
        }
        if spec.no_index {
          return Ok(());
        }
        let now_ms = tso_physical_ms(txn.start_ts());
        let gin = self.gin(field_id, spec)?;
        let mut store = TxnGinStore::new(txn);
        gin.delete_at(&mut store, handle, now_ms, budget).await?;
      }
      FieldKind::Numeric => {
        let Some(old_value) = old_value else {
          return Ok(());
        };
        let FieldValue::Number(value) = old_value else {
          return Ok(());
        };
        if spec.sortable {
          delete_row(self, txn, field_id, old_value, node_id)?;
        }
        if spec.no_index {
          return Ok(());
        }
        let sortable = zset_sortable_encode(norm_float(*value));
        let key = self
          .key()
          .numeric_key(self.index_id(), field_id, sortable, node_id);
        txn.delete(&key)?;
      }
      FieldKind::Tag { .. } => {
        let Some(old_value) = old_value else {
          return Ok(());
        };
        let FieldValue::Tag(raw) = old_value else {
          return Ok(());
        };
        if spec.sortable {
          delete_row(self, txn, field_id, old_value, node_id)?;
        }
        if spec.no_index {
          return Ok(());
        }
        if let Some((separator, case_sensitive)) = spec.kind.tag_cfg() {
          for tag in raw.split(separator) {
            cpu::checkpoint()?;
            let tag = normalize_tag(tag, case_sensitive);
            if tag.is_empty() {
              continue;
            }
            let key = self
              .key()
              .tag_key(self.index_id(), field_id, tag.as_bytes(), node_id)?;
            txn.delete(&key)?;
          }
        }
      }
      FieldKind::Vector { algo, .. } => {
        if old_value.is_none() {
          return Ok(());
        }
        match algo {
          VectorAlgo::Flat => {
            txn.delete(&self.vector_key(field_id, node_id))?;
          }
          VectorAlgo::Hnsw => {
            let mut hnsw = self.hnsw(field_id, spec, txn.client().clone(), 64)?;
            hnsw.mark_tombstone_in_txn(txn, node_id)?;
          }
        }
      }
    }
    Ok(())
  }

  /// Writes text, numeric, tag and vector postings of one document.
  pub(crate) async fn write_posting<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    doc: &StoredDoc,
    node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let handle = Handle::Common(doc.key.to_vec());
    for (field_id, spec) in self.schema().field_li.iter().enumerate() {
      cpu::checkpoint()?;
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      let Some(value) = doc.field_map.get(&spec.name) else {
        continue;
      };
      let ctx = FieldCtx {
        field_id,
        spec,
        handle: &handle,
        node_id,
        budget,
      };
      self.write_field(txn, ctx, value, false).await?;
    }
    Ok(())
  }

  /// Removes every posting owned by one stored document.
  ///
  /// GIN removes the text postings through its per-field document handle, so a
  /// delete touches one handle row per field instead of every vocabulary term.
  pub(crate) async fn remove_posting<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    doc: &StoredDoc,
    node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let handle = Handle::Common(doc.key.to_vec());
    for (field_id, spec) in self.schema().field_li.iter().enumerate() {
      cpu::checkpoint()?;
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      let old_value = doc.field_map.get(&spec.name);
      let ctx = FieldCtx {
        field_id,
        spec,
        handle: &handle,
        node_id,
        budget,
      };
      self.remove_field(txn, ctx, old_value).await?;
    }
    Ok(())
  }
}
