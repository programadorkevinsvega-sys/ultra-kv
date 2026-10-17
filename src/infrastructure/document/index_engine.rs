use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, RwLock};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::entities::document::Document;
use crate::shared::error::KvResult;

/// Type of secondary index structure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IndexType {
    /// O(1) equality lookup index using hash table.
    Hash,
    /// Ordered range lookup index using BTree.
    BTree,
}

/// Comparable wrapper for JSON values to allow BTree ordering.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IndexKey(String);

impl IndexKey {
    pub fn from_value(val: &Value) -> Self {
        match val {
            Value::String(s) => Self(s.clone()),
            Value::Number(n) => Self(n.to_string()),
            Value::Bool(b) => Self(b.to_string()),
            _ => Self(val.to_string()),
        }
    }
}

impl PartialOrd for IndexKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IndexKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

/// Secondary index supporting Hash and BTree lookups over document fields.
pub struct SecondaryIndex {
    pub collection: String,
    pub field_path: String,
    pub index_type: IndexType,
    hash_map: DashMap<IndexKey, HashSet<String>>,
    btree_map: RwLock<BTreeMap<IndexKey, HashSet<String>>>,
}

impl SecondaryIndex {
    pub fn new(collection: String, field_path: String, index_type: IndexType) -> Self {
        Self {
            collection,
            field_path,
            index_type,
            hash_map: DashMap::new(),
            btree_map: RwLock::new(BTreeMap::new()),
        }
    }

    /// Inserts a document ID under a field value in the index.
    pub fn insert_entry(&self, value: &Value, doc_id: &str) {
        let key = IndexKey::from_value(value);
        match self.index_type {
            IndexType::Hash => {
                let mut set = self.hash_map.entry(key).or_default();
                set.insert(doc_id.to_string());
            }
            IndexType::BTree => {
                let mut btree = self.btree_map.write().unwrap();
                btree.entry(key).or_default().insert(doc_id.to_string());
            }
        }
    }

    /// Removes a document ID from an index entry.
    pub fn remove_entry(&self, value: &Value, doc_id: &str) {
        let key = IndexKey::from_value(value);
        match self.index_type {
            IndexType::Hash => {
                if let Some(mut set) = self.hash_map.get_mut(&key) {
                    set.remove(doc_id);
                }
            }
            IndexType::BTree => {
                let mut btree = self.btree_map.write().unwrap();
                if let Some(set) = btree.get_mut(&key) {
                    set.remove(doc_id);
                }
            }
        }
    }

    /// Performs exact equality lookup `$eq`.
    pub fn lookup_eq(&self, value: &Value) -> HashSet<String> {
        let key = IndexKey::from_value(value);
        match self.index_type {
            IndexType::Hash => self
                .hash_map
                .get(&key)
                .map(|set| set.clone())
                .unwrap_or_default(),
            IndexType::BTree => self
                .btree_map
                .read()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or_default(),
        }
    }

    /// Performs greater-than range lookup `$gt`.
    pub fn lookup_gt(&self, value: &Value) -> HashSet<String> {
        let key = IndexKey::from_value(value);
        let mut result = HashSet::new();
        let btree = self.btree_map.read().unwrap();

        for (_k, doc_ids) in
            btree.range((std::ops::Bound::Excluded(&key), std::ops::Bound::Unbounded))
        {
            result.extend(doc_ids.clone());
        }

        result
    }

    /// Performs less-than range lookup `$lt`.
    pub fn lookup_lt(&self, value: &Value) -> HashSet<String> {
        let key = IndexKey::from_value(value);
        let mut result = HashSet::new();
        let btree = self.btree_map.read().unwrap();

        for (_k, doc_ids) in
            btree.range((std::ops::Bound::Unbounded, std::ops::Bound::Excluded(&key)))
        {
            result.extend(doc_ids.clone());
        }

        result
    }
}

/// Central registry managing all secondary indices across collections.
pub struct IndexRegistry {
    indices: DashMap<String, Arc<SecondaryIndex>>,
}

impl IndexRegistry {
    pub fn new() -> Self {
        Self {
            indices: DashMap::new(),
        }
    }

    pub fn index_key(collection: &str, field_path: &str) -> String {
        format!("{collection}.{field_path}")
    }

    /// Registers a new secondary index for a collection field.
    pub fn create_index(
        &self,
        collection: &str,
        field_path: &str,
        index_type: IndexType,
    ) -> KvResult<Arc<SecondaryIndex>> {
        let key = Self::index_key(collection, field_path);
        let index = Arc::new(SecondaryIndex::new(
            collection.to_string(),
            field_path.to_string(),
            index_type,
        ));
        self.indices.insert(key, index.clone());
        Ok(index)
    }

    /// Returns an existing index for collection and field path.
    pub fn get_index(&self, collection: &str, field_path: &str) -> Option<Arc<SecondaryIndex>> {
        let key = Self::index_key(collection, field_path);
        self.indices.get(&key).map(|entry| entry.value().clone())
    }

    /// Updates indices when a document is inserted.
    pub fn on_document_inserted(&self, doc: &Document) {
        for entry in self.indices.iter() {
            let index = entry.value();
            if index.collection == doc.collection {
                let val_opt = doc.extract_field(&index.field_path);
                if let Some(val) = val_opt {
                    index.insert_entry(val, &doc.id);
                }
            }
        }
    }

    /// Updates indices when a document is updated.
    pub fn on_document_updated(&self, old_doc: &Document, new_doc: &Document) {
        for entry in self.indices.iter() {
            let index = entry.value();
            if index.collection == new_doc.collection {
                let old_val = old_doc.extract_field(&index.field_path);
                let new_val = new_doc.extract_field(&index.field_path);

                if old_val != new_val {
                    if let Some(val) = old_val {
                        index.remove_entry(val, &old_doc.id);
                    }
                    if let Some(val) = new_val {
                        index.insert_entry(val, &new_doc.id);
                    }
                }
            }
        }
    }

    /// Updates indices when a document is deleted.
    pub fn on_document_deleted(&self, doc: &Document) {
        for entry in self.indices.iter() {
            let index = entry.value();
            if index.collection == doc.collection {
                let val_opt = doc.extract_field(&index.field_path);
                if let Some(val) = val_opt {
                    index.remove_entry(val, &doc.id);
                }
            }
        }
    }
}

impl Default for IndexRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use serde_json::json;

    use super::*;
    use crate::domain::entities::document::DocumentStorageMode;

    #[test]
    fn hash_and_btree_index_lookups() {
        let hash_idx = SecondaryIndex::new("users".into(), "status".into(), IndexType::Hash);
        hash_idx.insert_entry(&json!("active"), "usr-1");
        hash_idx.insert_entry(&json!("active"), "usr-2");
        hash_idx.insert_entry(&json!("pending"), "usr-3");

        let active_set = hash_idx.lookup_eq(&json!("active"));
        assert_eq!(active_set.len(), 2);
        assert!(active_set.contains("usr-1"));

        let btree_idx = SecondaryIndex::new("users".into(), "age".into(), IndexType::BTree);
        btree_idx.insert_entry(&json!(20), "usr-1");
        btree_idx.insert_entry(&json!(30), "usr-2");
        btree_idx.insert_entry(&json!(40), "usr-3");

        let gt_25 = btree_idx.lookup_gt(&json!(25));
        assert_eq!(gt_25.len(), 2);
        assert!(gt_25.contains("usr-2"));
        assert!(gt_25.contains("usr-3"));
    }

    #[test]
    fn index_registry_lifecycle() {
        let registry = IndexRegistry::new();
        registry
            .create_index("users", "role", IndexType::Hash)
            .unwrap();

        let doc1 = Document::new(
            "u1".into(),
            "users".into(),
            json!({ "role": "admin" }),
            DocumentStorageMode::Cache,
            1000,
        );

        registry.on_document_inserted(&doc1);
        let index = registry.get_index("users", "role").unwrap();
        assert_eq!(index.lookup_eq(&json!("admin")).len(), 1);

        registry.on_document_deleted(&doc1);
        assert_eq!(index.lookup_eq(&json!("admin")).len(), 0);
    }
}
