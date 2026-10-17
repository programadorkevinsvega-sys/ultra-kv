use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::entities::storage::StorageClass;
use crate::shared::error::{KvError, KvResult};

/// Storage behavior mode for document entities mapped to UltraKV storage classes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DocumentStorageMode {
    /// In-memory cache mode (HOT / WARM).
    Cache,
    /// Persistent database mode (PERSISTENT / COLD).
    Database,
    /// Dual tier hybrid mode (HOT + PERSISTENT).
    Hybrid,
}

impl DocumentStorageMode {
    pub fn primary_storage_class(self) -> StorageClass {
        match self {
            Self::Cache => StorageClass::Hot,
            Self::Database => StorageClass::Persistent,
            Self::Hybrid => StorageClass::Hot,
        }
    }
}

/// Schemaless JSON Document entity stored under a collection namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Document {
    pub id: String,
    pub collection: String,
    pub version: u64,
    pub data: Value,
    pub storage_mode: DocumentStorageMode,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl Document {
    pub fn new(
        id: String,
        collection: String,
        data: Value,
        storage_mode: DocumentStorageMode,
        now_ms: u64,
    ) -> Self {
        Self {
            id,
            collection,
            version: 1,
            data,
            storage_mode,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        }
    }

    /// Generates the storage key under namespace `doc:{collection}:{id}`.
    pub fn storage_key(&self) -> Vec<u8> {
        format!("doc:{}:{}", self.collection, self.id).into_bytes()
    }

    pub fn validate(&self) -> KvResult<()> {
        if self.id.is_empty() {
            return Err(KvError::InvalidData("document id must not be empty"));
        }
        if self.collection.is_empty() {
            return Err(KvError::InvalidData(
                "document collection must not be empty",
            ));
        }
        if !self.data.is_object() {
            return Err(KvError::InvalidData("document data must be a JSON object"));
        }
        Ok(())
    }

    /// Extracts a JSON field value using a dot-separated field path (e.g. `user.profile.age`).
    pub fn extract_field<'a>(&'a self, field_path: &str) -> Option<&'a Value> {
        if field_path.is_empty() {
            return None;
        }

        let mut current = &self.data;
        for part in field_path.split('.') {
            match current {
                Value::Object(map) => {
                    current = map.get(part)?;
                }
                _ => return None,
            }
        }
        Some(current)
    }

    /// Applies a JSON `$set` partial update patch to document fields.
    pub fn apply_partial_update(&mut self, patch: &Value, now_ms: u64) -> KvResult<()> {
        let patch_obj = patch
            .as_object()
            .ok_or(KvError::InvalidData("patch must be a JSON object"))?;

        let doc_obj = self
            .data
            .as_object_mut()
            .ok_or(KvError::InvalidData("document data is not an object"))?;

        for (k, v) in patch_obj {
            doc_obj.insert(k.clone(), v.clone());
        }

        self.version += 1;
        self.updated_at_ms = now_ms;
        Ok(())
    }
}

/// JSON Query operators.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryOperator {
    Eq(Value),
    Gt(Value),
    Lt(Value),
    In(Vec<Value>),
}

/// Filter condition for a specific field path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentFilter {
    pub field_path: String,
    pub operator: QueryOperator,
}

impl DocumentFilter {
    pub fn matches(&self, doc: &Document) -> bool {
        let extracted = doc.extract_field(&self.field_path);
        match &self.operator {
            QueryOperator::Eq(expected) => match extracted {
                Some(val) => val == expected,
                None => false,
            },
            QueryOperator::Gt(expected) => match (extracted, expected) {
                (Some(Value::Number(a)), Value::Number(b)) => {
                    a.as_f64().unwrap_or(0.0) > b.as_f64().unwrap_or(0.0)
                }
                (Some(Value::String(a)), Value::String(b)) => a > b,
                _ => false,
            },
            QueryOperator::Lt(expected) => match (extracted, expected) {
                (Some(Value::Number(a)), Value::Number(b)) => {
                    a.as_f64().unwrap_or(0.0) < b.as_f64().unwrap_or(0.0)
                }
                (Some(Value::String(a)), Value::String(b)) => a < b,
                _ => false,
            },
            QueryOperator::In(expected_list) => match extracted {
                Some(val) => expected_list.contains(val),
                None => false,
            },
        }
    }
}

/// Structured query tree supporting `$and` and `$or` logical groups.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentQuery {
    pub collection: String,
    pub filters: Vec<DocumentFilter>,
    pub and_queries: Vec<DocumentQuery>,
    pub or_queries: Vec<DocumentQuery>,
}

impl DocumentQuery {
    pub fn new(collection: String) -> Self {
        Self {
            collection,
            filters: Vec::new(),
            and_queries: Vec::new(),
            or_queries: Vec::new(),
        }
    }

    pub fn with_filter(mut self, field_path: String, operator: QueryOperator) -> Self {
        self.filters.push(DocumentFilter {
            field_path,
            operator,
        });
        self
    }

    pub fn matches(&self, doc: &Document) -> bool {
        if doc.collection != self.collection {
            return false;
        }

        // Direct filters (all must match)
        for filter in &self.filters {
            if !filter.matches(doc) {
                return false;
            }
        }

        // AND group (all must match)
        for q in &self.and_queries {
            if !q.matches(doc) {
                return false;
            }
        }

        // OR group (at least one must match if non-empty)
        if !self.or_queries.is_empty() {
            let matched_or = self.or_queries.iter().any(|q| q.matches(doc));
            if !matched_or {
                return false;
            }
        }

        true
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use serde_json::json;

    use super::*;

    #[test]
    fn document_field_extraction_and_update() {
        let mut doc = Document::new(
            "usr-1".into(),
            "users".into(),
            json!({
                "name": "Alice",
                "age": 30,
                "profile": { "city": "Madrid" }
            }),
            DocumentStorageMode::Cache,
            1000,
        );

        assert_eq!(doc.extract_field("name"), Some(&json!("Alice")));
        assert_eq!(doc.extract_field("profile.city"), Some(&json!("Madrid")));
        assert_eq!(doc.extract_field("missing"), None);

        doc.apply_partial_update(&json!({ "age": 31, "status": "active" }), 2000)
            .unwrap();
        assert_eq!(doc.version, 2);
        assert_eq!(doc.extract_field("age"), Some(&json!(31)));
        assert_eq!(doc.extract_field("status"), Some(&json!("active")));
    }

    #[test]
    fn document_query_matching() {
        let doc = Document::new(
            "usr-1".into(),
            "users".into(),
            json!({
                "role": "admin",
                "score": 95,
                "tags": ["prod", "us-east"]
            }),
            DocumentStorageMode::Database,
            1000,
        );

        let query = DocumentQuery::new("users".into())
            .with_filter("role".into(), QueryOperator::Eq(json!("admin")))
            .with_filter("score".into(), QueryOperator::Gt(json!(90)));

        assert!(query.matches(&doc));

        let query_mismatch = DocumentQuery::new("users".into())
            .with_filter("score".into(), QueryOperator::Lt(json!(50)));

        assert!(!query_mismatch.matches(&doc));
    }
}
