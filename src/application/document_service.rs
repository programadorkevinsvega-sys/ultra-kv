use std::sync::Arc;

use serde_json::Value;

use crate::domain::entities::document::{Document, DocumentQuery};
use crate::infrastructure::document::document_engine::DocumentEngine;
use crate::infrastructure::document::index_engine::{IndexRegistry, IndexType, SecondaryIndex};
use crate::shared::error::KvResult;

/// Application service facade for schemaless JSON document management and secondary index orchestration.
pub struct DocumentService {
    document_engine: Arc<DocumentEngine>,
    index_registry: Arc<IndexRegistry>,
}

impl DocumentService {
    pub fn new() -> Self {
        let index_registry = Arc::new(IndexRegistry::new());
        let document_engine = Arc::new(DocumentEngine::new(index_registry.clone()));

        Self {
            document_engine,
            index_registry,
        }
    }

    /// Creates a secondary Hash or BTree index on a collection field path.
    pub fn create_index(
        &self,
        collection: &str,
        field_path: &str,
        index_type: IndexType,
    ) -> KvResult<Arc<SecondaryIndex>> {
        self.index_registry
            .create_index(collection, field_path, index_type)
    }

    /// Inserts a new document into a collection.
    pub fn insert_document(&self, doc: Document) -> KvResult<()> {
        self.document_engine.insert(doc)
    }

    /// Retrieves a document by collection and ID.
    pub fn get_document(&self, collection: &str, id: &str) -> KvResult<Option<Document>> {
        self.document_engine.get(collection, id)
    }

    /// Applies a JSON `$set` partial update to an existing document.
    pub fn update_document(
        &self,
        collection: &str,
        id: &str,
        patch: &Value,
        now_ms: u64,
    ) -> KvResult<Document> {
        self.document_engine
            .update_partial(collection, id, patch, now_ms)
    }

    /// Deletes a document by collection and ID.
    pub fn delete_document(&self, collection: &str, id: &str) -> KvResult<bool> {
        self.document_engine.delete(collection, id)
    }

    /// Executes a JSON query using secondary indices or full collection scan fallback.
    pub fn find_documents(&self, query: &DocumentQuery) -> KvResult<Vec<Document>> {
        self.document_engine.find(query)
    }

    /// Executes a JSON query with optional field sorting, pagination limit and offset.
    pub fn find_and_paginate(
        &self,
        query: &DocumentQuery,
        sort_by_field: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> KvResult<(Vec<Document>, usize)> {
        self.document_engine
            .find_and_paginate(query, sort_by_field, limit, offset)
    }

    pub fn index_registry(&self) -> &IndexRegistry {
        self.index_registry.as_ref()
    }
}

impl Default for DocumentService {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use serde_json::json;

    use super::*;
    use crate::domain::entities::document::{DocumentStorageMode, QueryOperator};

    #[test]
    fn document_service_end_to_end_flow() {
        let service = DocumentService::new();
        service
            .create_index("orders", "total", IndexType::BTree)
            .unwrap();

        let doc1 = Document::new(
            "ord-100".into(),
            "orders".into(),
            json!({ "customer": "Alice", "total": 150 }),
            DocumentStorageMode::Database,
            1000,
        );

        service.insert_document(doc1).unwrap();

        let query = DocumentQuery::new("orders".into())
            .with_filter("total".into(), QueryOperator::Gt(json!(100)));

        let (docs, count) = service
            .find_and_paginate(&query, Some("total"), 10, 0)
            .unwrap();

        assert_eq!(count, 1);
        assert_eq!(docs[0].id, "ord-100");
    }
}
