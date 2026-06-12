//! Raft replicated log.

use serde::{Deserialize, Serialize};

/// Her log entry'nin term ve index'i vardır.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// Raft term bu entry'nin yazıldığı dönem.
    pub term: u64,
    /// Log index (1'den başlar).
    pub index: u64,
    /// Uygulama verisi.
    pub command: Vec<u8>,
}

/// Raft replicated log — term/index ile sıralı entry listesi.
#[derive(Debug, Default)]
pub struct RaftLog {
    entries: Vec<LogEntry>,
    /// Son commit edilmiş index.
    commit_index: u64,
    /// Son uygulanan index.
    last_applied: u64,
    /// Snapshot'ta kapsanan son log index (compact sonrası).
    snapshot_index: u64,
    /// Snapshot'ta kapsanan son log term.
    snapshot_term: u64,
}

impl RaftLog {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Son entry'nin index'ini döner (log boşsa snapshot_index, o da yoksa 0).
    #[must_use]
    pub fn last_index(&self) -> u64 {
        self.entries.last().map_or(self.snapshot_index, |e| e.index)
    }

    /// Son entry'nin term'ini döner (log boşsa snapshot_term).
    #[must_use]
    pub fn last_term(&self) -> u64 {
        self.entries.last().map_or(self.snapshot_term, |e| e.term)
    }

    /// Commit index'i döner.
    #[must_use]
    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    /// Uygulanan index'i döner.
    #[must_use]
    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    /// Snapshot bilgisini döner.
    #[must_use]
    pub fn snapshot_index(&self) -> u64 {
        self.snapshot_index
    }

    /// Entry sayısını döner.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Log'u belirli bir index'e kadar compact eder (dahil).
    /// Snapshot alındıktan sonra çağrılır — eski entry'ler silinir.
    /// Döndürür: silinen entry sayısı.
    pub fn compact(&mut self, through_index: u64) -> usize {
        if through_index <= self.snapshot_index {
            return 0;
        }
        // through_index'teki entry'nin term'ini bul.
        if let Some(entry) = self.get(through_index) {
            self.snapshot_term = entry.term;
        }
        self.snapshot_index = through_index;

        // entries vec'ten snapshot_index ve altını sil.
        let before = self.entries.len();
        self.entries.retain(|e| e.index > through_index);
        before - self.entries.len()
    }

    /// Yeni bir entry ekler.
    pub fn append(&mut self, term: u64, command: Vec<u8>) -> u64 {
        let index = self.last_index() + 1;
        self.entries.push(LogEntry {
            term,
            index,
            command,
        });
        index
    }

    /// Birden fazla komutu tek seferde ekler — batch propose için.
    /// Döndürür: (ilk_index, son_index, eklenen LogEntry'ler).
    pub fn append_batch(&mut self, term: u64, commands: Vec<Vec<u8>>) -> (u64, u64, Vec<LogEntry>) {
        let first_index = self.last_index() + 1;
        let mut entries = Vec::with_capacity(commands.len());
        for (i, command) in commands.into_iter().enumerate() {
            let index = first_index + i as u64;
            let entry = LogEntry {
                term,
                index,
                command,
            };
            self.entries.push(entry.clone());
            entries.push(entry);
        }
        let last_index = self.last_index();
        (first_index, last_index, entries)
    }

    /// Verilen index'teki entry'yi döner.
    #[must_use]
    pub fn get(&self, index: u64) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        self.entries.get((index - 1) as usize)
    }

    /// Storage'dan yüklenen entry'leri geri yükler (node restart).
    pub fn restore(&mut self, entries: Vec<LogEntry>) {
        self.entries = entries;
        // commit_index ve last_applied sıfırdan başlar;
        // Raft protokolü gereği bunlar snapshot meta'dan set edilir.
    }

    /// `prev_index`'ten sonraki entry'leri döner (AppendEntries için).
    #[must_use]
    pub fn entries_from(&self, prev_index: u64) -> Vec<LogEntry> {
        let start = prev_index as usize;
        if start >= self.entries.len() {
            return vec![];
        }
        self.entries[start..].to_vec()
    }

    /// Follower'da tutarsız entry'leri sil, yenileri ekle.
    pub fn append_entries(
        &mut self,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<LogEntry>,
    ) -> bool {
        // prev_index tutarlılık kontrolü.
        if prev_index > 0 {
            match self.get(prev_index) {
                Some(e) if e.term == prev_term => {}
                _ => return false,
            }
        }

        // Çakışan entry'leri sil.
        if prev_index < self.entries.len() as u64 {
            self.entries.truncate(prev_index as usize);
        }

        // Yeni entry'leri ekle.
        self.entries.extend(entries);
        true
    }

    /// Commit index'i günceller (sadece ileri gidebilir).
    pub fn commit(&mut self, index: u64) {
        if index > self.commit_index {
            self.commit_index = index.min(self.last_index());
        }
    }

    /// Commit edilmiş ama henüz uygulanmamış entry'leri döner ve apply eder.
    pub fn drain_applied(&mut self) -> Vec<LogEntry> {
        let mut applied = Vec::new();
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            if let Some(e) = self.get(self.last_applied) {
                applied.push(e.clone());
            }
        }
        applied
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_log_has_zero_index_and_term() {
        let log = RaftLog::new();
        assert_eq!(log.last_index(), 0);
        assert_eq!(log.last_term(), 0);
        assert!(log.is_empty());
    }

    #[test]
    fn append_increments_index() {
        let mut log = RaftLog::new();
        let i1 = log.append(1, b"cmd1".to_vec());
        let i2 = log.append(1, b"cmd2".to_vec());
        assert_eq!(i1, 1);
        assert_eq!(i2, 2);
        assert_eq!(log.last_index(), 2);
    }

    #[test]
    fn get_returns_correct_entry() {
        let mut log = RaftLog::new();
        log.append(1, b"hello".to_vec());
        log.append(2, b"world".to_vec());
        assert_eq!(log.get(1).unwrap().term, 1);
        assert_eq!(log.get(2).unwrap().term, 2);
        assert!(log.get(3).is_none());
        assert!(log.get(0).is_none());
    }

    #[test]
    fn commit_and_drain_applied() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());
        log.append(1, b"b".to_vec());
        log.append(1, b"c".to_vec());

        log.commit(2);
        let applied = log.drain_applied();
        assert_eq!(applied.len(), 2);
        assert_eq!(applied[0].command, b"a");
        assert_eq!(applied[1].command, b"b");

        // İkinci drain boş olmalı.
        assert!(log.drain_applied().is_empty());
    }

    #[test]
    fn commit_cannot_go_backwards() {
        let mut log = RaftLog::new();
        log.append(1, b"x".to_vec());
        log.commit(1);
        log.commit(0); // geri gidemez
        assert_eq!(log.commit_index(), 1);
    }

    #[test]
    fn append_entries_truncates_conflict() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());
        log.append(1, b"b".to_vec());
        log.append(1, b"c".to_vec());

        // Term 2 ile prev_index=1 üzerinden yeni entry'ler.
        let new_entries = vec![
            LogEntry {
                term: 2,
                index: 2,
                command: b"X".to_vec(),
            },
            LogEntry {
                term: 2,
                index: 3,
                command: b"Y".to_vec(),
            },
        ];
        let ok = log.append_entries(1, 1, new_entries);
        assert!(ok);
        assert_eq!(log.last_index(), 3);
        assert_eq!(log.get(2).unwrap().command, b"X");
        assert_eq!(log.get(3).unwrap().command, b"Y");
    }

    #[test]
    fn append_entries_rejects_wrong_prev_term() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());

        // prev_term yanlış.
        let ok = log.append_entries(1, 99, vec![]);
        assert!(!ok, "yanlış prev_term reddedilmeli");
    }

    #[test]
    fn entries_from_returns_correct_slice() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());
        log.append(1, b"b".to_vec());
        log.append(1, b"c".to_vec());

        let entries = log.entries_from(1);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].command, b"b");
    }
}
