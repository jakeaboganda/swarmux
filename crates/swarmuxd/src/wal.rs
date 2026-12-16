//! Append-only on-disk log of a session's PTY output.
//!
//! Record layout, little-endian: `seq: u64`, `len: u32`, `crc32: u32`, then
//! `len` bytes. The checksum covers `seq`, `len` and the data.
//!
//! Writes go to the page cache without `fsync`, so the log survives the daemon
//! being killed but may lose its tail on power loss. A torn tail is detected
//! by the checksum and ignored on replay.

use std::{
    fs::{File, OpenOptions},
    io::{self, BufReader, Read, Write},
    path::{Path, PathBuf},
};

use swarmux_proto::Seq;

const CURRENT: &str = "output.wal";
const PREVIOUS: &str = "output.wal.1";
const HEADER_LEN: usize = 16;
/// Larger than any chunk the PTY reader produces; bounds allocation on replay.
const MAX_RECORD_LEN: u32 = 1024 * 1024;

pub struct Wal {
    dir: PathBuf,
    file: File,
    size: u64,
    segment_limit: u64,
}

fn checksum(seq: u64, len: u32, data: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&seq.to_le_bytes());
    h.update(&len.to_le_bytes());
    h.update(data);
    h.finalize()
}

fn open_append(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

impl Wal {
    /// Open the log in `dir`. At most two segments of `segment_limit` bytes
    /// are kept; older output is discarded.
    pub fn open(dir: &Path, segment_limit: u64) -> io::Result<Wal> {
        let file = open_append(&dir.join(CURRENT))?;
        let size = file.metadata()?.len();
        Ok(Wal {
            dir: dir.to_owned(),
            file,
            size,
            segment_limit,
        })
    }

    pub fn append(&mut self, seq: Seq, data: &[u8]) -> io::Result<()> {
        let record_len = (HEADER_LEN + data.len()) as u64;
        if self.size > 0 && self.size + record_len > self.segment_limit {
            std::fs::rename(self.dir.join(CURRENT), self.dir.join(PREVIOUS))?;
            self.file = open_append(&self.dir.join(CURRENT))?;
            self.size = 0;
        }
        let len = data.len() as u32;
        let mut record = Vec::with_capacity(HEADER_LEN + data.len());
        record.extend_from_slice(&seq.0.to_le_bytes());
        record.extend_from_slice(&len.to_le_bytes());
        record.extend_from_slice(&checksum(seq.0, len, data).to_le_bytes());
        record.extend_from_slice(data);
        self.file.write_all(&record)?;
        self.size += record_len;
        Ok(())
    }

    /// Feed every intact record in `dir` to `sink`, oldest first. Reading of a
    /// segment stops at its first truncated or corrupt record.
    pub fn replay(dir: &Path, mut sink: impl FnMut(Seq, &[u8])) -> io::Result<()> {
        for name in [PREVIOUS, CURRENT] {
            let file = match File::open(dir.join(name)) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let mut reader = BufReader::new(file);
            let mut data = Vec::new();
            loop {
                let mut header = [0u8; HEADER_LEN];
                if reader.read_exact(&mut header).is_err() {
                    break;
                }
                let seq = u64::from_le_bytes(header[0..8].try_into().unwrap());
                let len = u32::from_le_bytes(header[8..12].try_into().unwrap());
                let crc = u32::from_le_bytes(header[12..16].try_into().unwrap());
                if len > MAX_RECORD_LEN {
                    break;
                }
                data.resize(len as usize, 0);
                if reader.read_exact(&mut data).is_err() || checksum(seq, len, &data) != crc {
                    break;
                }
                sink(Seq(seq), &data);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_all(dir: &Path) -> Vec<(u64, Vec<u8>)> {
        let mut out = Vec::new();
        Wal::replay(dir, |seq, data| out.push((seq.0, data.to_vec()))).unwrap();
        out
    }

    #[test]
    fn records_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), 1 << 20).unwrap();
        wal.append(Seq(1), b"hello").unwrap();
        wal.append(Seq(2), b"").unwrap();
        drop(wal);
        let mut wal = Wal::open(dir.path(), 1 << 20).unwrap();
        wal.append(Seq(3), b"world").unwrap();
        assert_eq!(
            read_all(dir.path()),
            vec![(1, b"hello".to_vec()), (2, vec![]), (3, b"world".to_vec())]
        );
    }

    #[test]
    fn torn_tail_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), 1 << 20).unwrap();
        wal.append(Seq(1), b"intact").unwrap();
        wal.append(Seq(2), b"will be torn").unwrap();
        drop(wal);
        let path = dir.path().join(CURRENT);
        let len = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 3)
            .unwrap();
        assert_eq!(read_all(dir.path()), vec![(1, b"intact".to_vec())]);
    }

    #[test]
    fn corrupt_record_stops_replay() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), 1 << 20).unwrap();
        wal.append(Seq(1), b"aaaa").unwrap();
        wal.append(Seq(2), b"bbbb").unwrap();
        drop(wal);
        let path = dir.path().join(CURRENT);
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(read_all(dir.path()), vec![(1, b"aaaa".to_vec())]);
    }

    #[test]
    fn rotation_keeps_the_two_newest_segments_in_order() {
        let dir = tempfile::tempdir().unwrap();
        // Each record is 16 + 10 bytes; two fit in a 60 byte segment.
        let mut wal = Wal::open(dir.path(), 60).unwrap();
        for seq in 1..=7u64 {
            wal.append(Seq(seq), &[seq as u8; 10]).unwrap();
        }
        let seqs: Vec<u64> = read_all(dir.path()).into_iter().map(|(s, _)| s).collect();
        assert_eq!(seqs, vec![5, 6, 7], "segments [5,6] and [7] remain");
        assert!(std::fs::metadata(dir.path().join(CURRENT)).unwrap().len() <= 60);
    }
}
