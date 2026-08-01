use serde::{Deserialize, Serialize};
use wincode::{SchemaRead, SchemaWrite};

#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, SchemaWrite, SchemaRead, PartialEq, Eq, Hash,
)]
#[repr(u8)]
pub enum StorageClass {
    Hot = 1,
    Warm = 2,
    Cold = 3,
    Persistent = 4,
}

impl StorageClass {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Hot),
            2 => Some(Self::Warm),
            3 => Some(Self::Cold),
            4 => Some(Self::Persistent),
            _ => None,
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoragePlacement {
    RamOnly,
    RamAndDisk,
    DiskOnly,
    Durable,
}
