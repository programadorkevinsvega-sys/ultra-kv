use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum EngineTarget {

    Hot = 1,
    Warm = 2,
    Cold = 3,
    Persistent = 4,
    SharedNothing = 5,
}

impl EngineTarget {
    pub const ALL: [Self; 5] = [
        Self::Hot,
        Self::Warm,
        Self::Cold,
        Self::Persistent,
        Self::SharedNothing,
    ];

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Hot),
            2 => Some(Self::Warm),
            3 => Some(Self::Cold),
            4 => Some(Self::Persistent),
            5 => Some(Self::SharedNothing),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hot => "hot",
            Self::Warm => "warm",
            Self::Cold => "cold",
            Self::Persistent => "persistent",
            Self::SharedNothing => "shared_nothing",
        }
    }
}

impl fmt::Display for EngineTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::EngineTarget;

    #[test]
    fn engine_target_binary_ids_and_names_are_stable_and_total() {
        let expected = [
            (EngineTarget::Hot, 1, "hot"),
            (EngineTarget::Warm, 2, "warm"),
            (EngineTarget::Cold, 3, "cold"),
            (EngineTarget::Persistent, 4, "persistent"),
            (EngineTarget::SharedNothing, 5, "shared_nothing"),
        ];

        assert_eq!(EngineTarget::ALL.len(), expected.len());
        for ((target, id, name), listed) in expected.into_iter().zip(EngineTarget::ALL) {
            assert_eq!(listed, target);
            assert_eq!(target.as_u8(), id);
            assert_eq!(EngineTarget::from_u8(id), Some(target));
            assert_eq!(target.as_str(), name);
            assert_eq!(target.to_string(), name);
        }
        assert_eq!(EngineTarget::from_u8(0), None);
        assert_eq!(EngineTarget::from_u8(6), None);
        assert_eq!(EngineTarget::from_u8(u8::MAX), None);
    }
}
