use tokio::sync::mpsc;

use ultra_kv::{
    RealtimeEvent, RealtimeFrame, RealtimeOpcode, RealtimeService, StorageClass,
    SubscriptionTarget, decode_realtime_frame, encode_realtime_frame,
};

fn create_event(sequence: u64, doc_id: &[u8], payload: &[u8]) -> RealtimeEvent {
    RealtimeEvent {
        sequence,
        event_id: format!("evt-{sequence}"),
        collection: "users".into(),
        document_id: doc_id.to_vec(),
        version: 1,
        logical_timestamp: 1000 + sequence,
        opcode: RealtimeOpcode::Insert,
        payload: Some(payload.to_vec()),
        storage_class: StorageClass::Hot,
    }
}

#[tokio::test]
async fn realtime_subscriptions_document_collection_and_query_matching() {
    let service = RealtimeService::new(100, 100, 5000);

    let (tx1, mut rx1) = mpsc::channel(10);
    let (tx2, mut rx2) = mpsc::channel(10);
    let (tx3, mut rx3) = mpsc::channel(10);

    // Session 1: Document target
    service
        .create_session("sess-1".into(), "user-1".into(), 1000, "agent".into())
        .unwrap();
    service
        .subscribe(
            "sess-1".into(),
            SubscriptionTarget::Document {
                collection: "users".into(),
                document_id: b"usr-100".to_vec(),
            },
            tx1,
        )
        .unwrap();

    // Session 2: Collection target
    service
        .create_session("sess-2".into(), "user-2".into(), 1000, "agent".into())
        .unwrap();
    service
        .subscribe(
            "sess-2".into(),
            SubscriptionTarget::Collection {
                collection: "users".into(),
            },
            tx2,
        )
        .unwrap();

    // Session 3: Live Query target (role=admin)
    service
        .create_session("sess-3".into(), "user-3".into(), 1000, "agent".into())
        .unwrap();
    service
        .subscribe(
            "sess-3".into(),
            SubscriptionTarget::Query {
                collection: "users".into(),
                filter_key: "role".into(),
                filter_value: b"admin".to_vec(),
            },
            tx3,
        )
        .unwrap();

    assert_eq!(service.active_subscriptions_count(), 3);

    // Write 1: usr-100 with role=admin -> matches Sess 1, Sess 2, Sess 3
    let evt1 = create_event(1, b"usr-100", b"name=Alice;role=admin");
    service.publish_write_event(evt1).unwrap();

    assert_eq!(rx1.recv().await.unwrap().document_id, b"usr-100");
    assert_eq!(rx2.recv().await.unwrap().document_id, b"usr-100");
    assert_eq!(rx3.recv().await.unwrap().document_id, b"usr-100");

    // Write 2: usr-200 with role=guest -> matches ONLY Sess 2 (Collection target)
    let evt2 = create_event(2, b"usr-200", b"name=Bob;role=guest");
    service.publish_write_event(evt2).unwrap();

    assert_eq!(rx2.recv().await.unwrap().document_id, b"usr-200");
    assert!(rx1.try_recv().is_err(), "Session 1 must not match usr-200");
    assert!(
        rx3.try_recv().is_err(),
        "Session 3 must not match role=guest"
    );
}

#[tokio::test]
async fn realtime_reconnect_replay_from_sequence_checkpoint() {
    let service = RealtimeService::new(100, 100, 5000);

    for seq in 1..=10 {
        let evt = create_event(seq, format!("usr-{seq}").as_bytes(), b"data");
        service.publish_write_event(evt).unwrap();
    }

    // Reconnect client requesting events after sequence 4
    let replayed = service.reconnect_session(4, 100).unwrap();
    assert_eq!(replayed.len(), 6);
    assert_eq!(replayed[0].sequence, 5);
    assert_eq!(replayed[5].sequence, 10);
}

#[tokio::test]
async fn realtime_slow_client_backpressure_eviction() {
    let service = RealtimeService::new(100, 100, 5000);
    let (tx_slow, _rx_slow) = mpsc::channel(1); // Capacity 1 buffer

    service
        .create_session("sess-slow".into(), "user-slow".into(), 1000, "agent".into())
        .unwrap();

    service
        .subscribe(
            "sess-slow".into(),
            SubscriptionTarget::Collection {
                collection: "users".into(),
            },
            tx_slow,
        )
        .unwrap();

    assert_eq!(service.active_session_count(), 1);

    // Overflow buffer by publishing multiple events
    for seq in 1..=5 {
        let evt = create_event(seq, b"usr-x", b"overflow");
        service.publish_write_event(evt).unwrap();
    }

    // Slow client session must be evicted cleanly without locking server
    assert_eq!(service.active_session_count(), 0);
    assert_eq!(service.active_subscriptions_count(), 0);
}

#[test]
fn realtime_stream_codec_binary_frame_roundtrip() {
    let event = create_event(10, b"doc-1", b"payload");
    let frame = RealtimeFrame::EventPush { event };

    let encoded = encode_realtime_frame(&frame).unwrap();
    let decoded = decode_realtime_frame(&encoded).unwrap();

    assert_eq!(frame, decoded);
}
