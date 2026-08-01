use bytes::Bytes;

use crate::domain::entities::record::ValueRecord;
use crate::shared::error::{KvError, KvResult};

const COMMAND_ENVELOPE_BYTES: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WarmWriteSequence(u64);

impl WarmWriteSequence {
    pub fn new(value: u64) -> KvResult<Self> {
        if value == 0 {
            return Err(KvError::InvalidData(
                "warm write sequence must be greater than zero",
            ));
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn is_newer_than(self, applied: Option<Self>) -> bool {
        match applied {
            Some(applied) => self.0 > applied.0,
            None => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WarmWriteOperation {
    Upsert(ValueRecord),
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarmWriteCommand {
    pub sequence: WarmWriteSequence,
    pub key: Bytes,
    pub operation: WarmWriteOperation,
}

impl WarmWriteCommand {
    pub fn new(
        sequence: WarmWriteSequence,
        key: Bytes,
        operation: WarmWriteOperation,
    ) -> KvResult<Self> {
        if key.is_empty() {
            return Err(KvError::InvalidData(
                "warm write command key must not be empty",
            ));
        }
        Ok(Self {
            sequence,
            key,
            operation,
        })
    }

    pub fn estimated_bytes(&self) -> KvResult<usize> {
        let value_bytes = match &self.operation {
            WarmWriteOperation::Upsert(record) => record.value.len(),
            WarmWriteOperation::Delete => 0,
        };
        COMMAND_ENVELOPE_BYTES
            .checked_add(self.key.len())
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .ok_or(KvError::InvalidData(
                "warm write command size overflows usize",
            ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmWriteResult {
    Persisted,
    Superseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmPipelineHealth {
    Healthy,
    Degraded,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmAdmissionStage {
    Reserved,
    MemoryPublished,
    Enqueued,
    RolledBack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WarmAdmission {
    sequence: WarmWriteSequence,
    stage: WarmAdmissionStage,
}

impl WarmAdmission {
    pub const fn reserved(sequence: WarmWriteSequence) -> Self {
        Self {
            sequence,
            stage: WarmAdmissionStage::Reserved,
        }
    }

    pub const fn sequence(self) -> WarmWriteSequence {
        self.sequence
    }

    pub const fn stage(self) -> WarmAdmissionStage {
        self.stage
    }

    pub fn publish_memory(&mut self) -> KvResult<()> {
        if self.stage != WarmAdmissionStage::Reserved {
            return Err(KvError::InvalidData(
                "warm memory publication requires reserved capacity",
            ));
        }
        self.stage = WarmAdmissionStage::MemoryPublished;
        Ok(())
    }

    pub fn mark_enqueued(&mut self) -> KvResult<()> {
        if self.stage != WarmAdmissionStage::MemoryPublished {
            return Err(KvError::InvalidData(
                "warm enqueue requires published memory state",
            ));
        }
        self.stage = WarmAdmissionStage::Enqueued;
        Ok(())
    }

    pub fn mark_enqueue_failed_and_rolled_back(&mut self) -> KvResult<()> {
        if self.stage != WarmAdmissionStage::MemoryPublished {
            return Err(KvError::InvalidData(
                "warm rollback requires a failed enqueue after publication",
            ));
        }
        self.stage = WarmAdmissionStage::RolledBack;
        Ok(())
    }

    pub const fn can_ack(self) -> bool {
        matches!(self.stage, WarmAdmissionStage::Enqueued)
    }
}
