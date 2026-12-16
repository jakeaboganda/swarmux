//! Sequence-numbered ring buffer of PTY output chunks.

use std::{collections::VecDeque, sync::Arc};

use swarmux_proto::Seq;

/// Retains the newest chunks up to a byte budget. Chunk sequence numbers are
/// contiguous, so a client that knows the last one it saw can be replayed
/// exactly what it missed, for as long as that point is still retained.
pub struct Ring {
    chunks: VecDeque<(Seq, Arc<[u8]>)>,
    bytes: usize,
    capacity: usize,
    last: Seq,
}

impl Ring {
    pub fn new(capacity: usize) -> Ring {
        Ring {
            chunks: VecDeque::new(),
            bytes: 0,
            capacity,
            last: Seq::ZERO,
        }
    }

    /// Append a chunk and return the sequence number assigned to it.
    pub fn push(&mut self, data: Arc<[u8]>) -> Seq {
        let seq = self.last.next();
        self.insert(seq, data);
        seq
    }

    /// Re-insert a chunk read back from the log, keeping its original number.
    /// A jump in numbering discards what came before, since replay across a
    /// hole would silently lose output.
    pub fn restore(&mut self, seq: Seq, data: Arc<[u8]>) {
        if seq != self.last.next() {
            self.chunks.clear();
            self.bytes = 0;
        }
        self.insert(seq, data);
    }

    fn insert(&mut self, seq: Seq, data: Arc<[u8]>) {
        self.bytes += data.len();
        self.chunks.push_back((seq, data));
        self.last = seq;
        // Always keep the newest chunk, even if it alone exceeds the budget.
        while self.bytes > self.capacity && self.chunks.len() > 1 {
            if let Some((_, old)) = self.chunks.pop_front() {
                self.bytes -= old.len();
            }
        }
    }

    /// Newest sequence number assigned; `Seq::ZERO` before any output.
    pub fn last_seq(&self) -> Seq {
        self.last
    }

    /// Oldest sequence number still retained. One past `last_seq` when empty.
    pub fn first_seq(&self) -> Seq {
        self.chunks.front().map_or(self.last.next(), |(seq, _)| *seq)
    }

    /// Chunks after `after`, oldest first, stopping once `max_bytes` is
    /// reached (at least one chunk is returned if any is due).
    ///
    /// `None` means replay is impossible: either chunks following `after`
    /// have been evicted, or `after` is a number this ring never issued.
    pub fn after(&self, after: Seq, max_bytes: usize) -> Option<Vec<(Seq, Arc<[u8]>)>> {
        let first = self.first_seq();
        if after > self.last || after.next() < first {
            return None;
        }
        let skip = (after.next().0 - first.0) as usize;
        let mut out = Vec::new();
        let mut total = 0;
        for (seq, data) in self.chunks.iter().skip(skip) {
            if !out.is_empty() && total + data.len() > max_bytes {
                break;
            }
            total += data.len();
            out.push((*seq, data.clone()));
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(n: usize) -> Arc<[u8]> {
        vec![b'x'; n].into()
    }

    fn seqs(v: Option<Vec<(Seq, Arc<[u8]>)>>) -> Option<Vec<u64>> {
        v.map(|v| v.into_iter().map(|(s, _)| s.0).collect())
    }

    #[test]
    fn empty_ring_replays_nothing_from_zero() {
        let ring = Ring::new(100);
        assert_eq!(ring.last_seq(), Seq::ZERO);
        assert_eq!(ring.first_seq(), Seq(1));
        assert_eq!(seqs(ring.after(Seq::ZERO, 1000)), Some(vec![]));
        assert_eq!(
            seqs(ring.after(Seq(1), 1000)),
            None,
            "a seq never issued cannot be replayed from"
        );
    }

    #[test]
    fn replays_exactly_the_missed_chunks() {
        let mut ring = Ring::new(1000);
        for expected in 1..=5 {
            assert_eq!(ring.push(chunk(10)), Seq(expected));
        }
        assert_eq!(seqs(ring.after(Seq::ZERO, 1000)), Some(vec![1, 2, 3, 4, 5]));
        assert_eq!(seqs(ring.after(Seq(3), 1000)), Some(vec![4, 5]));
        assert_eq!(seqs(ring.after(Seq(5), 1000)), Some(vec![]));
        assert_eq!(seqs(ring.after(Seq(6), 1000)), None);
    }

    #[test]
    fn eviction_makes_older_gaps_unreplayable() {
        let mut ring = Ring::new(30);
        for _ in 0..10 {
            ring.push(chunk(10));
        }
        assert_eq!(ring.first_seq(), Seq(8));
        assert_eq!(ring.last_seq(), Seq(10));
        assert_eq!(
            seqs(ring.after(Seq(7), 1000)),
            Some(vec![8, 9, 10]),
            "boundary: nothing missing"
        );
        assert_eq!(seqs(ring.after(Seq(6), 1000)), None, "chunk 7 is gone");
        assert_eq!(seqs(ring.after(Seq::ZERO, 1000)), None);
    }

    #[test]
    fn an_oversized_chunk_is_still_kept() {
        let mut ring = Ring::new(10);
        ring.push(chunk(5));
        ring.push(chunk(500));
        assert_eq!(ring.first_seq(), Seq(2));
        assert_eq!(seqs(ring.after(Seq(1), 1)), Some(vec![2]));
    }

    #[test]
    fn batches_respect_the_byte_limit_but_always_make_progress() {
        let mut ring = Ring::new(1000);
        for _ in 0..5 {
            ring.push(chunk(10));
        }
        assert_eq!(seqs(ring.after(Seq::ZERO, 25)), Some(vec![1, 2]));
        assert_eq!(seqs(ring.after(Seq(2), 1)), Some(vec![3]));
    }

    #[test]
    fn restore_keeps_numbers_and_drops_history_before_a_hole() {
        let mut ring = Ring::new(1000);
        ring.restore(Seq(41), chunk(1));
        ring.restore(Seq(42), chunk(1));
        assert_eq!((ring.first_seq(), ring.last_seq()), (Seq(41), Seq(42)));
        ring.restore(Seq(50), chunk(1));
        assert_eq!((ring.first_seq(), ring.last_seq()), (Seq(50), Seq(50)));
        assert_eq!(ring.push(chunk(1)), Seq(51));
    }
}
