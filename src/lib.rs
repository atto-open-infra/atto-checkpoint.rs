//! In-memory publication model. No disk or remote durability is implied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub generation: u64,
    pub journal_position: u64,
    pub bytes: Vec<u8>,
}
#[derive(Default)]
pub struct Store {
    committed: Option<Snapshot>,
    pending: Option<Snapshot>,
}
impl Store {
    pub fn stage(&mut self, s: Snapshot) -> bool {
        if s.generation == 0
            || self.committed.as_ref().is_some_and(|c| {
                s.generation <= c.generation || s.journal_position < c.journal_position
            })
            || self.pending.is_some()
        {
            return false;
        }
        self.pending = Some(s);
        true
    }
    pub fn publish(&mut self) -> bool {
        match self.pending.take() {
            Some(s) => {
                self.committed = Some(s);
                true
            }
            None => false,
        }
    }
    pub fn crash(&mut self) {
        self.pending = None;
    }
    pub fn restore(&self) -> Option<&Snapshot> {
        self.committed.as_ref()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn snap(generation: u64) -> Snapshot {
        Snapshot {
            generation,
            journal_position: generation,
            bytes: vec![1],
        }
    }
    #[test]
    fn crash_before_publish() {
        let mut s = Store::default();
        assert!(s.stage(snap(1)));
        assert!(s.publish());
        assert!(s.stage(snap(2)));
        s.crash();
        assert_eq!(s.restore(), Some(&snap(1)));
        assert!(!s.stage(snap(1)));
    }
    #[test]
    fn crash_after_publish() {
        let mut s = Store::default();
        assert!(s.stage(snap(1)));
        assert!(s.publish());
        s.crash();
        assert_eq!(s.restore(), Some(&snap(1)));
    }
}

pub mod publication;
