use crate::domain::entities::node::NodeIdentity;
use crate::domain::entities::shard::ShardMap;
use crate::domain::ports::cluster_rpc::{ClusterRpcRequest, ClusterRpcResponse, RpcOpcode};
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

pub const RPC_MAGIC: u16 = 0x554B; // "UK"
pub const RPC_HEADER_LEN: usize = 8;
pub const RPC_MAX_PAYLOAD: usize = 8 * 1024 * 1024; // 8 MiB max payload

/// Encodes an RPC request into a binary byte vector.
pub fn encode_rpc_request(request: &ClusterRpcRequest) -> KvResult<Vec<u8>> {
    let opcode = request.opcode() as u8;
    let target = match request {
        ClusterRpcRequest::Get { target, .. }
        | ClusterRpcRequest::Put { target, .. }
        | ClusterRpcRequest::Delete { target, .. } => target.as_u8(),
        ClusterRpcRequest::Heartbeat { .. } | ClusterRpcRequest::ShardMapSync { .. } => 0,
    };

    let payload = match request {
        ClusterRpcRequest::Heartbeat { sender } => bincode::serialize(sender)
            .map_err(|err| KvError::Message(format!("rpc encode heartbeat error: {err}")))?,
        ClusterRpcRequest::Get { key, .. } => key.clone(),
        ClusterRpcRequest::Put {
            key,
            value,
            ttl_ms,
            ..
        } => {
            let mut buf = Vec::with_capacity(2 + key.len() + 1 + 8 + value.len());
            let key_len = u16::try_from(key.len()).map_err(|_| {
                KvError::InvalidRequest("key exceeds maximum RPC length of 65535 bytes")
            })?;
            buf.extend_from_slice(&key_len.to_le_bytes());
            buf.extend_from_slice(key);
            match ttl_ms {
                Some(ttl) => {
                    buf.push(1);
                    buf.extend_from_slice(&ttl.to_le_bytes());
                }
                None => {
                    buf.push(0);
                }
            }
            buf.extend_from_slice(value);
            buf
        }
        ClusterRpcRequest::Delete { key, .. } => key.clone(),
        ClusterRpcRequest::ShardMapSync { map } => bincode::serialize(map)
            .map_err(|err| KvError::Message(format!("rpc encode shard map error: {err}")))?,
    };

    if payload.len() > RPC_MAX_PAYLOAD {
        return Err(KvError::ProtocolPayloadTooLarge {
            actual: payload.len(),
            maximum: RPC_MAX_PAYLOAD,
        });
    }

    let payload_len = payload.len() as u32;
    let mut frame = Vec::with_capacity(RPC_HEADER_LEN + payload.len());
    frame.extend_from_slice(&RPC_MAGIC.to_le_bytes());
    frame.push(opcode);
    frame.push(target);
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// Decodes an RPC request from a raw byte slice.
pub fn decode_rpc_request(buf: &[u8]) -> KvResult<ClusterRpcRequest> {
    if buf.len() < RPC_HEADER_LEN {
        return Err(KvError::ProtocolFrameTooShort {
            actual: buf.len(),
            minimum: RPC_HEADER_LEN,
        });
    }

    let magic = u16::from_le_bytes([buf[0], buf[1]]);
    if magic != RPC_MAGIC {
        return Err(KvError::Protocol("invalid RPC magic header"));
    }

    let opcode_raw = buf[2];
    let opcode = RpcOpcode::from_u8(opcode_raw)
        .ok_or(KvError::Protocol("unknown RPC opcode"))?;

    let target_raw = buf[3];
    let payload_len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;

    if payload_len > RPC_MAX_PAYLOAD {
        return Err(KvError::ProtocolPayloadTooLarge {
            actual: payload_len,
            maximum: RPC_MAX_PAYLOAD,
        });
    }

    if buf.len() < RPC_HEADER_LEN + payload_len {
        return Err(KvError::ProtocolPayloadLengthMismatch {
            declared: payload_len,
            actual: buf.len() - RPC_HEADER_LEN,
        });
    }

    let payload = &buf[RPC_HEADER_LEN..RPC_HEADER_LEN + payload_len];

    match opcode {
        RpcOpcode::Heartbeat => {
            let sender: NodeIdentity = bincode::deserialize(payload).map_err(|err| {
                KvError::Message(format!("invalid heartbeat identity payload: {err}"))
            })?;
            Ok(ClusterRpcRequest::Heartbeat { sender })
        }
        RpcOpcode::Get => {
            let target = EngineTarget::from_u8(target_raw)
                .ok_or(KvError::UnknownEngineTarget { target_id: target_raw })?;
            Ok(ClusterRpcRequest::Get {
                target,
                key: payload.to_vec(),
            })
        }
        RpcOpcode::Put => {
            let target = EngineTarget::from_u8(target_raw)
                .ok_or(KvError::UnknownEngineTarget { target_id: target_raw })?;
            if payload.len() < 3 {
                return Err(KvError::Protocol("invalid PUT RPC payload: too short"));
            }
            let key_len = u16::from_le_bytes([payload[0], payload[1]]) as usize;
            if payload.len() < 2 + key_len + 1 {
                return Err(KvError::Protocol("invalid PUT RPC payload key bounds"));
            }
            let key = payload[2..2 + key_len].to_vec();
            let has_ttl = payload[2 + key_len];
            let (ttl_ms, val_offset) = if has_ttl == 1 {
                if payload.len() < 2 + key_len + 1 + 8 {
                    return Err(KvError::Protocol("invalid PUT RPC payload TTL bounds"));
                }
                let ttl_bytes: [u8; 8] = payload[2 + key_len + 1..2 + key_len + 9]
                    .try_into()
                    .unwrap();
                (Some(u64::from_le_bytes(ttl_bytes)), 2 + key_len + 9)
            } else {
                (None, 2 + key_len + 1)
            };
            let value = payload[val_offset..].to_vec();
            Ok(ClusterRpcRequest::Put {
                target,
                key,
                value,
                ttl_ms,
            })
        }
        RpcOpcode::Delete => {
            let target = EngineTarget::from_u8(target_raw)
                .ok_or(KvError::UnknownEngineTarget { target_id: target_raw })?;
            Ok(ClusterRpcRequest::Delete {
                target,
                key: payload.to_vec(),
            })
        }
        RpcOpcode::ShardMapSync => {
            let map: ShardMap = bincode::deserialize(payload).map_err(|err| {
                KvError::Message(format!("invalid shard map payload: {err}"))
            })?;
            Ok(ClusterRpcRequest::ShardMapSync { map })
        }
    }
}

/// Encodes an RPC response into a binary byte vector.
pub fn encode_rpc_response(response: &ClusterRpcResponse) -> KvResult<Vec<u8>> {
    let mut buf = Vec::new();
    match response {
        ClusterRpcResponse::OkValue(Some(val)) => {
            buf.push(0x00); // Status OK
            buf.extend_from_slice(&(val.len() as u32).to_le_bytes());
            buf.extend_from_slice(val);
        }
        ClusterRpcResponse::OkValue(None) => {
            buf.push(0x01); // Key Not Found
            buf.extend_from_slice(&0_u32.to_le_bytes());
        }
        ClusterRpcResponse::OkSuccess => {
            buf.push(0x00); // Status OK
            buf.extend_from_slice(&0_u32.to_le_bytes());
        }
        ClusterRpcResponse::OkDeleted(deleted) => {
            buf.push(if *deleted { 0x00 } else { 0x01 });
            buf.extend_from_slice(&0_u32.to_le_bytes());
        }
        ClusterRpcResponse::ErrSlotNotOwned { slot, owner_addr } => {
            buf.push(0x02); // SlotNotOwned
            let addr_bytes = owner_addr.as_bytes();
            let payload_len = 2 + 2 + addr_bytes.len();
            buf.extend_from_slice(&(payload_len as u32).to_le_bytes());
            buf.extend_from_slice(&slot.to_le_bytes());
            buf.extend_from_slice(&(addr_bytes.len() as u16).to_le_bytes());
            buf.extend_from_slice(addr_bytes);
        }
        ClusterRpcResponse::ErrNodeUnreachable { node_id } => {
            buf.push(0x03); // NodeUnreachable
            let id_bytes = node_id.as_bytes();
            let payload_len = 2 + id_bytes.len();
            buf.extend_from_slice(&(payload_len as u32).to_le_bytes());
            buf.extend_from_slice(&(id_bytes.len() as u16).to_le_bytes());
            buf.extend_from_slice(id_bytes);
        }
        ClusterRpcResponse::ErrMessage(msg) => {
            buf.push(0xFF); // Generic Error Message
            let msg_bytes = msg.as_bytes();
            let payload_len = 2 + msg_bytes.len();
            buf.extend_from_slice(&(payload_len as u32).to_le_bytes());
            buf.extend_from_slice(&(msg_bytes.len() as u16).to_le_bytes());
            buf.extend_from_slice(msg_bytes);
        }
    }
    Ok(buf)
}

/// Decodes an RPC response from a raw byte slice.
pub fn decode_rpc_response(buf: &[u8]) -> KvResult<ClusterRpcResponse> {
    if buf.len() < 5 {
        return Err(KvError::ProtocolFrameTooShort {
            actual: buf.len(),
            minimum: 5,
        });
    }

    let status = buf[0];
    let payload_len = u32::from_le_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;

    if buf.len() < 5 + payload_len {
        return Err(KvError::ProtocolPayloadLengthMismatch {
            declared: payload_len,
            actual: buf.len() - 5,
        });
    }

    let payload = &buf[5..5 + payload_len];

    match status {
        0x00 => {
            if payload_len == 0 {
                Ok(ClusterRpcResponse::OkSuccess)
            } else {
                Ok(ClusterRpcResponse::OkValue(Some(payload.to_vec())))
            }
        }
        0x01 => Ok(ClusterRpcResponse::OkValue(None)),
        0x02 => {
            if payload.len() < 4 {
                return Err(KvError::Protocol("invalid SlotNotOwned response payload"));
            }
            let slot = u16::from_le_bytes([payload[0], payload[1]]);
            let addr_len = u16::from_le_bytes([payload[2], payload[3]]) as usize;
            if payload.len() < 4 + addr_len {
                return Err(KvError::Protocol("invalid SlotNotOwned address bounds"));
            }
            let owner_addr = String::from_utf8(payload[4..4 + addr_len].to_vec())
                .map_err(|_| KvError::Protocol("invalid utf-8 owner address"))?;
            Ok(ClusterRpcResponse::ErrSlotNotOwned { slot, owner_addr })
        }
        0x03 => {
            if payload.len() < 2 {
                return Err(KvError::Protocol(
                    "invalid NodeUnreachable response payload",
                ));
            }
            let id_len = u16::from_le_bytes([payload[0], payload[1]]) as usize;
            if payload.len() < 2 + id_len {
                return Err(KvError::Protocol("invalid NodeUnreachable ID bounds"));
            }
            let node_id = String::from_utf8(payload[2..2 + id_len].to_vec())
                .map_err(|_| KvError::Protocol("invalid utf-8 node ID"))?;
            Ok(ClusterRpcResponse::ErrNodeUnreachable { node_id })
        }
        0xFF => {
            if payload.len() < 2 {
                return Err(KvError::Protocol("invalid ErrorMessage response payload"));
            }
            let msg_len = u16::from_le_bytes([payload[0], payload[1]]) as usize;
            if payload.len() < 2 + msg_len {
                return Err(KvError::Protocol("invalid ErrorMessage message bounds"));
            }
            let msg = String::from_utf8(payload[2..2 + msg_len].to_vec())
                .map_err(|_| KvError::Protocol("invalid utf-8 error message"))?;
            Ok(ClusterRpcResponse::ErrMessage(msg))
        }
        unknown => Err(KvError::ProtocolResponseTargetMismatch {
            expected: 0x00,
            actual: unknown,
        }),
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::node::{NodeId, NodeState};

    fn test_identity() -> NodeIdentity {
        NodeIdentity {
            id: NodeId::from_raw(42),
            rpc_addr: "10.0.1.42:7380".parse().unwrap(),
            client_addr: "10.0.1.42:6379".parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 5000,
        }
    }

    #[test]
    fn rpc_get_request_roundtrip() {
        let req = ClusterRpcRequest::Get {
            target: EngineTarget::Hot,
            key: b"test-key".to_vec(),
        };
        let encoded = encode_rpc_request(&req).unwrap();
        let decoded = decode_rpc_request(&encoded).unwrap();
        assert_eq!(req, decoded);
    }

    #[test]
    fn rpc_put_request_roundtrip_with_and_without_ttl() {
        let req_with_ttl = ClusterRpcRequest::Put {
            target: EngineTarget::Warm,
            key: b"my-key".to_vec(),
            value: b"my-value".to_vec(),
            ttl_ms: Some(10000),
        };
        let encoded1 = encode_rpc_request(&req_with_ttl).unwrap();
        let decoded1 = decode_rpc_request(&encoded1).unwrap();
        assert_eq!(req_with_ttl, decoded1);

        let req_no_ttl = ClusterRpcRequest::Put {
            target: EngineTarget::Persistent,
            key: b"persistent-key".to_vec(),
            value: b"persistent-value".to_vec(),
            ttl_ms: None,
        };
        let encoded2 = encode_rpc_request(&req_no_ttl).unwrap();
        let decoded2 = decode_rpc_request(&encoded2).unwrap();
        assert_eq!(req_no_ttl, decoded2);
    }

    #[test]
    fn rpc_delete_and_heartbeat_roundtrips() {
        let req_del = ClusterRpcRequest::Delete {
            target: EngineTarget::Cold,
            key: b"del-key".to_vec(),
        };
        let encoded_del = encode_rpc_request(&req_del).unwrap();
        let decoded_del = decode_rpc_request(&encoded_del).unwrap();
        assert_eq!(req_del, decoded_del);

        let req_hb = ClusterRpcRequest::Heartbeat {
            sender: test_identity(),
        };
        let encoded_hb = encode_rpc_request(&req_hb).unwrap();
        let decoded_hb = decode_rpc_request(&encoded_hb).unwrap();
        assert_eq!(req_hb, decoded_hb);
    }

    #[test]
    fn rpc_response_roundtrips() {
        let res_val = ClusterRpcResponse::OkValue(Some(b"hello world".to_vec()));
        let enc_val = encode_rpc_response(&res_val).unwrap();
        let dec_val = decode_rpc_response(&enc_val).unwrap();
        assert_eq!(res_val, dec_val);

        let res_none = ClusterRpcResponse::OkValue(None);
        let enc_none = encode_rpc_response(&res_none).unwrap();
        let dec_none = decode_rpc_response(&enc_none).unwrap();
        assert_eq!(res_none, dec_none);

        let res_ok = ClusterRpcResponse::OkSuccess;
        let enc_ok = encode_rpc_response(&res_ok).unwrap();
        let dec_ok = decode_rpc_response(&enc_ok).unwrap();
        assert_eq!(res_ok, dec_ok);

        let res_slot_err = ClusterRpcResponse::ErrSlotNotOwned {
            slot: 1234,
            owner_addr: "10.0.1.2:7380".into(),
        };
        let enc_slot = encode_rpc_response(&res_slot_err).unwrap();
        let dec_slot = decode_rpc_response(&enc_slot).unwrap();
        assert_eq!(res_slot_err, dec_slot);

        let res_unreach = ClusterRpcResponse::ErrNodeUnreachable {
            node_id: "node_abc".into(),
        };
        let enc_unreach = encode_rpc_response(&res_unreach).unwrap();
        let dec_unreach = decode_rpc_response(&enc_unreach).unwrap();
        assert_eq!(res_unreach, dec_unreach);

        let res_msg = ClusterRpcResponse::ErrMessage("disk full".into());
        let enc_msg = encode_rpc_response(&res_msg).unwrap();
        let dec_msg = decode_rpc_response(&enc_msg).unwrap();
        assert_eq!(res_msg, dec_msg);
    }

    #[test]
    fn rpc_codec_rejects_invalid_magic_and_short_frames() {
        assert!(decode_rpc_request(b"short").is_err());

        let mut bad_magic = encode_rpc_request(&ClusterRpcRequest::Get {
            target: EngineTarget::Hot,
            key: b"k".to_vec(),
        })
        .unwrap();
        bad_magic[0] = 0x00;
        assert!(decode_rpc_request(&bad_magic).is_err());
    }
}
