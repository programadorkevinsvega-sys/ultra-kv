use serde_json::json;

use ultra_kv::{
    Document, DocumentQuery, DocumentService, DocumentStorageMode, ExecutionPlan, IndexType,
    QueryOperator, QueryOptimizer,
};

fn create_user_doc(id: &str, name: &str, age: u64, status: &str, role: &str) -> Document {
    Document::new(
        id.into(),
        "users".into(),
        json!({
            "name": name,
            "age": age,
            "status": status,
            "role": role,
        }),
        DocumentStorageMode::Database,
        1000,
    )
}

#[test]
fn document_db_crud_and_partial_set_update() {
    let service = DocumentService::new();

    let doc = create_user_doc("u-100", "Alice", 30, "active", "admin");
    service.insert_document(doc).unwrap();

    let fetched = service.get_document("users", "u-100").unwrap().unwrap();
    assert_eq!(fetched.extract_field("name"), Some(&json!("Alice")));
    assert_eq!(fetched.version, 1);

    // Apply partial update
    let updated = service
        .update_document(
            "users",
            "u-100",
            &json!({ "age": 31, "city": "Madrid" }),
            2000,
        )
        .unwrap();

    assert_eq!(updated.version, 2);
    assert_eq!(updated.extract_field("age"), Some(&json!(31)));
    assert_eq!(updated.extract_field("city"), Some(&json!("Madrid")));

    // Delete
    assert!(service.delete_document("users", "u-100").unwrap());
    assert!(service.get_document("users", "u-100").unwrap().is_none());
}

#[test]
fn document_db_hash_and_btree_indexed_queries() {
    let service = DocumentService::new();

    // Create Hash index on status and BTree index on age
    service
        .create_index("users", "status", IndexType::Hash)
        .unwrap();
    service
        .create_index("users", "age", IndexType::BTree)
        .unwrap();

    service
        .insert_document(create_user_doc("u-1", "Alice", 25, "active", "admin"))
        .unwrap();
    service
        .insert_document(create_user_doc("u-2", "Bob", 35, "active", "user"))
        .unwrap();
    service
        .insert_document(create_user_doc("u-3", "Charlie", 45, "pending", "user"))
        .unwrap();

    // 1. Hash index query ($eq)
    let hash_query = DocumentQuery::new("users".into())
        .with_filter("status".into(), QueryOperator::Eq(json!("active")));

    let plan = QueryOptimizer::select_plan(&hash_query, service.index_registry());
    match plan {
        ExecutionPlan::IndexScan { index_name, .. } => {
            assert_eq!(index_name, "users.status");
        }
        ExecutionPlan::FullCollectionScan { .. } => panic!("must use Hash index"),
    }

    let active_docs = service.find_documents(&hash_query).unwrap();
    assert_eq!(active_docs.len(), 2);

    // 2. BTree index query ($gt)
    let btree_query =
        DocumentQuery::new("users".into()).with_filter("age".into(), QueryOperator::Gt(json!(30)));

    let btree_plan = QueryOptimizer::select_plan(&btree_query, service.index_registry());
    match btree_plan {
        ExecutionPlan::IndexScan { index_name, .. } => {
            assert_eq!(index_name, "users.age");
        }
        ExecutionPlan::FullCollectionScan { .. } => panic!("must use BTree index"),
    }

    let older_docs = service.find_documents(&btree_query).unwrap();
    assert_eq!(older_docs.len(), 2);
}

#[test]
fn document_db_complex_operators_in_and_or() {
    let service = DocumentService::new();

    service
        .insert_document(create_user_doc("u-1", "Alice", 25, "active", "admin"))
        .unwrap();
    service
        .insert_document(create_user_doc("u-2", "Bob", 35, "pending", "manager"))
        .unwrap();
    service
        .insert_document(create_user_doc("u-3", "Charlie", 45, "suspended", "user"))
        .unwrap();

    // Query with $in
    let in_query = DocumentQuery::new("users".into()).with_filter(
        "role".into(),
        QueryOperator::In(vec![json!("admin"), json!("manager")]),
    );

    let in_docs = service.find_documents(&in_query).unwrap();
    assert_eq!(in_docs.len(), 2);

    // Query with $or
    let mut or_branch1 = DocumentQuery::new("users".into());
    or_branch1.filters.push(ultra_kv::DocumentFilter {
        field_path: "status".into(),
        operator: QueryOperator::Eq(json!("active")),
    });

    let mut or_branch2 = DocumentQuery::new("users".into());
    or_branch2.filters.push(ultra_kv::DocumentFilter {
        field_path: "status".into(),
        operator: QueryOperator::Eq(json!("suspended")),
    });

    let mut main_or_query = DocumentQuery::new("users".into());
    main_or_query.or_queries.push(or_branch1);
    main_or_query.or_queries.push(or_branch2);

    let or_docs = service.find_documents(&main_or_query).unwrap();
    assert_eq!(or_docs.len(), 2);
}

#[test]
fn document_db_sorting_and_pagination() {
    let service = DocumentService::new();

    for i in 1..=10 {
        let doc = Document::new(
            format!("doc-{i}"),
            "scores".into(),
            json!({ "score": i * 10 }),
            DocumentStorageMode::Cache,
            1000,
        );
        service.insert_document(doc).unwrap();
    }

    let query = DocumentQuery::new("scores".into());
    let (window, total) = service
        .find_and_paginate(&query, Some("score"), 3, 2)
        .unwrap();

    assert_eq!(total, 10);
    assert_eq!(window.len(), 3);
    assert_eq!(window[0].extract_field("score"), Some(&json!(30)));
    assert_eq!(window[1].extract_field("score"), Some(&json!(40)));
    assert_eq!(window[2].extract_field("score"), Some(&json!(50)));
}
