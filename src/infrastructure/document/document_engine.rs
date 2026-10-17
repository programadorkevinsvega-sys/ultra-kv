use std::sync::Arc;

use dashmap::DashMap;
use serde_json::Value;

use crate::domain::entities::document::{Document, DocumentQuery};
use crate::infrastructure::document::index_engine::IndexRegistry;
use crate::infrastructure::document::query_optimizer::{ExecutionPlan, QueryOptimizer};
use crate::shared::error::{KvError, KvResult};

/// Core storage and query engine for schemaless JSON documents.
pub struct DocumentEngine {
    storage: DashMap<Vec<u8>, Document>,
    collections: DashMap<String, usize>,
    index_registry: Arc<IndexRegistry>,
}

impl DocumentEngine {
    pub fn new(index_registry: Arc<IndexRegistry>) -> Self {
        Self {
            storage: DashMap::new(),
            collections: DashMap::new(),
            index_registry,
        }
    }

    /// Inserts a document into a collection, updating secondary indices atomically.
    pub fn insert(&self, doc: Document) -> KvResult<()> {
        doc.validate()?;

        let key = doc.storage_key();
        if self.storage.contains_key(&key) {
            return Err(KvError::Message(format!(
                "document {} already exists in collection {}",
                doc.id, doc.collection
            )));
        }

        self.storage.insert(key, doc.clone());
        self.collections
            .entry(doc.collection.clone())
            .and_modify(|c| *c += 1)
            .or_insert(1);

        self.index_registry.on_document_inserted(&doc);
        Ok(())
    }

    /// Retrieves a document by collection and ID.
    pub fn get(&self, collection: &str, id: &str) -> KvResult<Option<Document>> {
        let key = format!("doc:{collection}:{id}").into_bytes();
        Ok(self.storage.get(&key).map(|entry| entry.value().clone()))
    }

    /// Applies a partial JSON `$set` update to an existing document.
    pub fn update_partial(
        &self,
        collection: &str,
        id: &str,
        patch: &Value,
        now_ms: u64,
    ) -> KvResult<Document> {
        let key = format!("doc:{collection}:{id}").into_bytes();
        let mut entry = self.storage.get_mut(&key).ok_or_else(|| {
            KvError::Message(format!(
                "document {id} not found in collection {collection}"
            ))
        })?;

        let old_doc = entry.value().clone();
        let mut updated_doc = old_doc.clone();
        updated_doc.apply_partial_update(patch, now_ms)?;

        *entry.value_mut() = updated_doc.clone();

        self.index_registry
            .on_document_updated(&old_doc, &updated_doc);

        Ok(updated_doc)
    }

    /// Deletes a document from a collection, updating secondary indices.
    pub fn delete(&self, collection: &str, id: &str) -> KvResult<bool> {
        let key = format!("doc:{collection}:{id}").into_bytes();
        if let Some((_, doc)) = self.storage.remove(&key) {
            self.collections
                .entry(collection.to_string())
                .and_modify(|c| {
                    if *c > 0 {
                        *c -= 1;
                    }
                });
            self.index_registry.on_document_deleted(&doc);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Executes a JSON query using the Query Optimizer and returns matching documents.
    pub fn find(&self, query: &DocumentQuery) -> KvResult<Vec<Document>> {
        let plan = QueryOptimizer::select_plan(query, &self.index_registry);
        let mut matched_docs = Vec::new();

        match plan {
            ExecutionPlan::IndexScan { candidate_ids, .. } => {
                for id in candidate_ids {
                    if let Some(doc) = self.get(&query.collection, &id)? {
                        let is_match = query.matches(&doc);
                        if is_match {
                            matched_docs.push(doc);
                        }
                    }
                }
            }
            ExecutionPlan::FullCollectionScan { collection } => {
                let prefix = format!("doc:{collection}:");
                for entry in self.storage.iter() {
                    let doc = entry.value();
                    if entry.key().starts_with(prefix.as_bytes()) && query.matches(doc) {
                        matched_docs.push(doc.clone());
                    }
                }
            }
        }

        Ok(matched_docs)
    }

    /// Executes a query with optional field sorting, pagination limit and offset.
    pub fn find_and_paginate(
        &self,
        query: &DocumentQuery,
        sort_by_field: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> KvResult<(Vec<Document>, usize)> {
        let mut results = self.find(query)?;
        let total_count = results.len();

        if let Some(field_path) = sort_by_field {
            results.sort_by(|a, b| {
                let val_a = a.extract_field(field_path);
                let val_b = b.extract_field(field_path);
                match (val_a, val_b) {
                    (Some(Value::Number(na)), Some(Value::Number(nb))) => {
                        let fa = na.as_f64().unwrap_or(0.0);
                        let fb = nb.as_f64().unwrap_or(0.0);
                        fa.partial_cmp(&fb).unwrap_or(std::cmp::Ordering::Equal)
                    }
                    (Some(Value::String(sa)), Some(Value::String(sb))) => sa.cmp(sb),
                    (Some(va), Some(vb)) => va.to_string().cmp(&vb.to_string()),
                    (Some(_), None) => std::cmp::Ordering::Greater,
                    (None, Some(_)) => std::cmp::Ordering::Less,
                    (None, None) => std::cmp::Ordering::Equal,
                }
            });
        }

        let paginated = results
            .into_iter()
            .skip(offset)
            .take(limit.max(1))
            .collect();

        Ok((paginated, total_count))
    }

    /// Returns index registry associated with this engine.
    pub fn index_registry(&self) -> &IndexRegistry {
        self.index_registry.as_ref()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use serde_json::json;

    use super::*;
    use crate::domain::entities::document::{DocumentStorageMode, QueryOperator};

    use crate::infrastructure::document::index_engine::IndexType;

    #[test]
    fn document_engine_crud_and_indexing() {
        let registry = Arc::new(IndexRegistry::new());
        registry
            .create_index("users", "city", IndexType::Hash)
            .unwrap();

        let engine = DocumentEngine::new(registry);

        let doc1 = Document::new(
            "u1".into(),
            "users".into(),
            json!({ "name": "Alice", "city": "Berlin" }),
            DocumentStorageMode::Cache,
            1000,
        );

        engine.insert(doc1).unwrap();
        assert_eq!(engine.get("users", "u1").unwrap().unwrap().id, "u1");

        // Partial Update
        let updated = engine
            .update_partial("users", "u1", &json!({ "city": "Tokyo" }), 2000)
            .unwrap();
        assert_eq!(updated.extract_field("city"), Some(&json!("Tokyo")));

        // Query with Hash index
        let query = DocumentQuery::new("users".into())
            .with_filter("city".into(), QueryOperator::Eq(json!("Tokyo")));
        let found = engine.find(&query).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, "u1");

        // Delete
        assert!(engine.delete("users", "u1").unwrap());
        assert!(engine.get("users", "u1").unwrap().is_none());
    }
}
