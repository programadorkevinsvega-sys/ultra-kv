use std::collections::HashSet;

use crate::domain::entities::document::{DocumentQuery, QueryOperator};
use crate::infrastructure::document::index_engine::{IndexRegistry, IndexType};


/// Execution plan selected by the Query Optimizer.
pub enum ExecutionPlan {
    /// Optimized scan using secondary index candidate matching IDs.
    IndexScan {
        index_name: String,
        candidate_ids: HashSet<String>,
    },
    /// Full collection scan fallback.
    FullCollectionScan { collection: String },
}

/// Query optimizer analyzing filters to select optimal secondary indices.
pub struct QueryOptimizer;

impl QueryOptimizer {
    /// Selects the best execution plan for a document query.
    pub fn select_plan(query: &DocumentQuery, registry: &IndexRegistry) -> ExecutionPlan {
        for filter in &query.filters {
            if let Some(index) = registry.get_index(&query.collection, &filter.field_path) {
                match (&filter.operator, index.index_type) {
                    (QueryOperator::Eq(val), IndexType::Hash)
                    | (QueryOperator::Eq(val), IndexType::BTree) => {
                        let candidate_ids = index.lookup_eq(val);
                        return ExecutionPlan::IndexScan {
                            index_name: format!("{}.{}", query.collection, filter.field_path),
                            candidate_ids,
                        };
                    }
                    (QueryOperator::Gt(val), IndexType::BTree) => {
                        let candidate_ids = index.lookup_gt(val);
                        return ExecutionPlan::IndexScan {
                            index_name: format!("{}.{}", query.collection, filter.field_path),
                            candidate_ids,
                        };
                    }
                    (QueryOperator::Lt(val), IndexType::BTree) => {
                        let candidate_ids = index.lookup_lt(val);
                        return ExecutionPlan::IndexScan {
                            index_name: format!("{}.{}", query.collection, filter.field_path),
                            candidate_ids,
                        };
                    }
                    _ => {}
                }
            }
        }

        ExecutionPlan::FullCollectionScan {
            collection: query.collection.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use serde_json::json;

    use super::*;

    #[test]
    fn query_optimizer_selects_index_scan_over_full_scan() {
        let registry = IndexRegistry::new();
        registry
            .create_index("users", "email", IndexType::Hash)
            .unwrap();

        let query = DocumentQuery::new("users".into())
            .with_filter("email".into(), QueryOperator::Eq(json!("user@test.com")));

        let plan = QueryOptimizer::select_plan(&query, &registry);
        match plan {
            ExecutionPlan::IndexScan { index_name, .. } => {
                assert_eq!(index_name, "users.email");
            }
            ExecutionPlan::FullCollectionScan { .. } => panic!("should select index scan"),
        }

        let unindexed_query = DocumentQuery::new("users".into())
            .with_filter("unindexed_field".into(), QueryOperator::Eq(json!(123)));

        let fallback_plan = QueryOptimizer::select_plan(&unindexed_query, &registry);
        match fallback_plan {
            ExecutionPlan::FullCollectionScan { collection } => {
                assert_eq!(collection, "users");
            }
            ExecutionPlan::IndexScan { .. } => panic!("should fallback to full scan"),
        }
    }
}
