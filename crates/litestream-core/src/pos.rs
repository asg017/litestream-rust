//! Replication position tracking.

use litestream_ltx::TXID;

/// Tracks the current replication position of a database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pos {
    /// Current transaction ID.
    pub txid: TXID,
}

impl Pos {
    /// Returns true if this position represents no replication (TXID 0).
    pub fn is_zero(&self) -> bool {
        self.txid == 0
    }
}

impl std::fmt::Display for Pos {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "txid={}", self.txid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pos_default_is_zero() {
        let pos = Pos::default();
        assert!(pos.is_zero());
        assert_eq!(pos.txid, 0);
    }

    #[test]
    fn test_pos_display() {
        let pos = Pos { txid: 42 };
        assert_eq!(pos.to_string(), "txid=42");
    }
}
