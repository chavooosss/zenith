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

    /// Snapshot sınırındaki entry'nin term'i.
    #[must_use]
    pub fn snapshot_term(&self) -> u64 {
        self.snapshot_term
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
        // Log'un ötesini compact etmek hayalet snapshot sınırı yaratır
        // (last_index() var olmayan entry'leri işaret etmeye başlar).
        if through_index > self.last_index() {
            return 0;
        }
        // Snapshot sınırının term'i, o index'teki entry'nin term'idir.
        // Bulunamıyorsa log tutarsızdır — compaction'ı yapma.
        let Some(term) = self.get(through_index).map(|e| e.term) else {
            return 0;
        };
        self.snapshot_term = term;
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

    /// Raft log index'ini `entries` vec'indeki konuma çevirir.
    ///
    /// Compaction sonrası `entries[0]` artık index 1 değildir — ilk kalan
    /// entry `snapshot_index + 1`'dir. Konum hesabı yapan HER yol bu
    /// dönüşümü kullanmak zorundadır; doğrudan `index - 1` kullanmak
    /// compaction'dan sonra tüm log'u erişilemez hâle getirir.
    ///
    /// `None` = index snapshot'ın içinde kalıyor (artık log'da yok) ya da 0.
    fn position(&self, index: u64) -> Option<usize> {
        if index == 0 || index <= self.snapshot_index {
            return None;
        }
        usize::try_from(index - self.snapshot_index - 1).ok()
    }

    /// Verilen index'teki entry'yi döner.
    #[must_use]
    pub fn get(&self, index: u64) -> Option<&LogEntry> {
        self.entries.get(self.position(index)?)
    }

    /// Verilen index'teki term — fotoğraf sınırı DAHİL.
    ///
    /// `get()` fotoğrafın kapsadığı index'ler için `None` döner; o index'in
    /// term'i artık `snapshot_term`'dedir. AppendEntries'in `prev_log_term`
    /// alanını hesaplayan yol bunu kullanmak zorundadır.
    ///
    /// `get(prev).map_or(0, ..)` kullanmak, lider tam kendi fotoğraf
    /// sınırından gönderim yaptığında term'i 0 yapıyordu. Follower gerçek
    /// term'i beklediği için AppendEntries'i reddediyor, lider next_index'i
    /// geri alıp yeniden fotoğraf gönderiyor ve düğüm hiç yetişemiyordu:
    /// fotoğraf gider, uygulanır, ardından aynı fotoğraf tekrar gönderilir.
    ///
    /// `None` = index ne log'da ne de fotoğraf sınırında.
    #[must_use]
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.snapshot_index {
            // index 0 ve snapshot yoksa term de 0'dır — geçerli başlangıç.
            return Some(self.snapshot_term);
        }
        self.get(index).map(|e| e.term)
    }

    /// Storage'dan yüklenen entry'leri geri yükler (node restart).
    ///
    /// Compact edilmiş bir log restore ediliyorsa `restore_snapshot_meta`
    /// ÖNCE çağrılmalıdır — yoksa entry'lerin index tabanı yanlış hesaplanır.
    pub fn restore(&mut self, entries: Vec<LogEntry>) {
        self.entries = entries;
        // commit_index ve last_applied snapshot sınırından başlar: snapshot'ın
        // kapsadığı entry'ler tanım gereği zaten apply edilmiştir.
        self.commit_index = self.commit_index.max(self.snapshot_index);
        self.last_applied = self.last_applied.max(self.snapshot_index);
    }

    /// Alınan bir fotoğrafı uygular: log tamamen atılır ve sınır fotoğrafın
    /// kapsadığı yere taşınır.
    ///
    /// Follower çok geride kaldığında (ihtiyaç duyduğu entry'ler lider
    /// tarafından compact edilmiş) tek kurtuluş yolu budur. Fotoğraf sınırına
    /// kadar olan her şey tanım gereği commit edilmiş ve uygulanmıştır.
    ///
    /// Fotoğrafın kapsadığı index mevcut son index'ten küçükse çağrı yok
    /// sayılır — geriye gitmek log kaybına yol açardı.
    pub fn install_snapshot(&mut self, last_included_index: u64, last_included_term: u64) -> bool {
        if last_included_index <= self.snapshot_index {
            return false;
        }

        // Fotoğraf sınırındaki entry elimizde ve term'i uyuşuyorsa, log'un
        // gerisi tutarlıdır — sadece o noktaya kadarını kes, kalanı koru.
        if let Some(entry) = self.get(last_included_index) {
            if entry.term == last_included_term {
                self.compact(last_included_index);
                self.commit_index = self.commit_index.max(last_included_index);
                self.last_applied = self.last_applied.max(last_included_index);
                return true;
            }
        }

        // Aksi hâlde log'umuz fotoğrafla çelişiyor: tamamen at.
        self.entries.clear();
        self.snapshot_index = last_included_index;
        self.snapshot_term = last_included_term;
        self.commit_index = last_included_index;
        self.last_applied = last_included_index;
        true
    }

    /// Restart sonrası snapshot sınırını geri yükler (storage'daki meta'dan).
    ///
    /// `restore`'dan önce çağrılmalıdır.
    pub fn restore_snapshot_meta(&mut self, last_included_index: u64, last_included_term: u64) {
        self.snapshot_index = last_included_index;
        self.snapshot_term = last_included_term;
        self.commit_index = self.commit_index.max(last_included_index);
        self.last_applied = self.last_applied.max(last_included_index);
    }

    /// `prev_index`'ten sonraki entry'leri döner (AppendEntries için).
    ///
    /// `prev_index` snapshot'ın gerisindeyse boş döner — o follower'a normal
    /// replikasyon yapılamaz, snapshot transferi gerekir.
    ///
    /// Sınırsızdır; ağ üzerinden gönderim için `entries_from_capped` kullanın.
    #[must_use]
    pub fn entries_from(&self, prev_index: u64) -> Vec<LogEntry> {
        self.entries_from_capped(prev_index, usize::MAX, usize::MAX)
    }

    /// `entries_from`'un sayı ve bayt sınırlı hâli — ağa gönderim için.
    ///
    /// Sınırsız sürüm, geride kalmış her follower için log kuyruğunun
    /// TAMAMINI klonlar. Lider bunu her heartbeat'te (100 ms) her peer için
    /// yaptığından, 20 peer'lık bir cluster'da saniyede 200 tam klon anlamına
    /// gelir; üstelik ortaya çıkan mesaj wire frame sınırını (16 MiB) aşabilir.
    ///
    /// Geride kalan follower birkaç turda yetişir — heartbeat 100 ms olduğu
    /// için bu pratikte gecikme yaratmaz.
    ///
    /// Not: tek bir entry `max_bytes`'ı aşsa bile en az bir entry döndürülür;
    /// aksi hâlde büyük bir entry replikasyonu kalıcı olarak kilitlerdi.
    #[must_use]
    pub fn entries_from_capped(
        &self,
        prev_index: u64,
        max_entries: usize,
        max_bytes: usize,
    ) -> Vec<LogEntry> {
        if prev_index < self.snapshot_index {
            return vec![];
        }
        let Ok(start) = usize::try_from(prev_index - self.snapshot_index) else {
            return vec![];
        };
        if start >= self.entries.len() {
            return vec![];
        }

        let mut out = Vec::new();
        let mut bytes = 0usize;
        for entry in &self.entries[start..] {
            if !out.is_empty()
                && (out.len() >= max_entries
                    || bytes.saturating_add(entry.command.len()) > max_bytes)
            {
                break;
            }
            bytes = bytes.saturating_add(entry.command.len());
            out.push(entry.clone());
        }
        out
    }

    /// Follower'da tutarsız entry'leri sil, yenileri ekle.
    pub fn append_entries(
        &mut self,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<LogEntry>,
    ) -> Option<usize> {
        // prev_index snapshot'ın gerisinde: bu follower çok geride kalmış,
        // eksik entry'ler artık log'da yok. Snapshot transferi gerekir.
        if prev_index < self.snapshot_index {
            return None;
        }

        // prev_index tutarlılık kontrolü.
        if prev_index == self.snapshot_index {
            // Snapshot sınırındayız — term karşılaştırması snapshot_term'e karşı.
            if prev_index > 0 && prev_term != self.snapshot_term {
                return None;
            }
        } else {
            match self.get(prev_index) {
                Some(e) if e.term == prev_term => {}
                _ => return None,
            }
        }

        // Raft §5.3: ÇAKIŞMA, aynı index'te FARKLI term demektir. Var olan ve
        // birebir eşleşen entry'lere DOKUNULMAZ.
        //
        // Eskiden burada prev_index sonrası koşulsuz kesiliyor ve gelen
        // entry'lerin tamamı yeniden ekleniyordu. Lider aynı entry'leri
        // yeniden gönderdiğinde (Raft'ta normal) bu iki soruna yol açıyordu:
        //
        //   1. Performans: node her AppendEntries'te tüm entry'leri "yeni"
        //      sayıp diske yazdırıyordu; append-only dosya çakışan index
        //      görünce TÜM log dosyasını yeniden yazıyordu. Ölçüldü:
        //      replikasyon saniyede ~640 yerine ~19 entry'de kalıyordu.
        //      Commit ilerleyemediği için log sıkıştırması hiç tetiklenmiyor,
        //      dolayısıyla geride kalan node'a gönderilecek fotoğraf hiç
        //      üretilmiyordu.
        //
        //   2. Doğruluk: gecikmiş ya da kısa bir AppendEntries geldiğinde,
        //      follower'ın zaten sahip olduğu SONRAKİ entry'ler siliniyordu.
        //      Follower bunları daha önce onaylamışsa, lider o onaya dayanarak
        //      commit etmiş olabilir — onaylanmış bir yazmanın kopyası yok
        //      edilmiş olur.
        let mut new_from = entries.len();
        for (i, incoming) in entries.iter().enumerate() {
            let log_index = prev_index + 1 + i as u64;
            // Konum hesabı `position()` üzerinden yapılır — compaction sonrası
            // entries[0] artık index 1 değildir.
            let Some(pos) = self.position(log_index) else {
                new_from = i;
                break;
            };

            match self.entries.get(pos) {
                // Aynı index, aynı term — zaten var, dokunma.
                Some(existing) if existing.term == incoming.term => {}
                // Aynı index, FARKLI term — gerçek çakışma: buradan itibaren sil.
                Some(_) => {
                    self.entries.truncate(pos);
                    new_from = i;
                    break;
                }
                // Log burada bitiyor — buradan itibaren hepsi yeni.
                None => {
                    new_from = i;
                    break;
                }
            }
        }

        if new_from < entries.len() {
            self.entries.extend(entries.into_iter().skip(new_from));
        }
        Some(new_from)
    }

    /// `index`'ten SONRAKİ entry'leri siler (`index`'in kendisi kalır).
    ///
    /// Diske yazılamayan entry'leri bellekten geri almak için kullanılır:
    /// yazılmamış bir entry'yi log'da tutmak, sonraki turlarda gerçekte var
    /// olmayan bir ilerleme gösterir.
    pub fn truncate_after(&mut self, index: u64) {
        if index < self.snapshot_index {
            return;
        }
        let Ok(keep) = usize::try_from(index - self.snapshot_index) else {
            return;
        };
        if keep < self.entries.len() {
            self.entries.truncate(keep);
        }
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
        assert!(ok.is_some());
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
        assert!(ok.is_none(), "yanlış prev_term reddedilmeli");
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

    // -----------------------------------------------------------------------
    // Compaction regresyon testleri
    //
    // Hata: `get`/`entries_from`/`append_entries` konumsal indeksleme yapıyor
    // ve `compact()`'in yarattığı kaymayı hesaba katmıyordu. Sonuç: log
    // COMPACT_THRESHOLD'u (1000) aştığı anda replikasyon sessizce ölüyor ve
    // commit edilmiş entry'ler hiç apply edilmeden kayboluyordu.
    // -----------------------------------------------------------------------

    /// Compact edilmiş log'u kurar: 1..=1200 entry, sonra compact(1000).
    fn compacted_log() -> RaftLog {
        let mut log = RaftLog::new();
        for i in 1..=1200u64 {
            log.append(1, format!("cmd-{i}").into_bytes());
        }
        assert_eq!(log.compact(1000), 1000, "1000 entry silinmeliydi");
        log
    }

    #[test]
    fn compaction_keeps_remaining_entries_reachable() {
        let log = compacted_log();
        assert_eq!(log.last_index(), 1200);
        assert_eq!(log.len(), 200);

        // Snapshot'tan SONRAKİ entry'ler hâlâ okunabilmeli.
        for idx in [1001u64, 1100, 1200] {
            let entry = log
                .get(idx)
                .unwrap_or_else(|| panic!("get({idx}) compaction sonrası None döndü"));
            assert_eq!(entry.index, idx);
            assert_eq!(entry.command, format!("cmd-{idx}").into_bytes());
        }

        // Snapshot'ın İÇİNDE kalanlar artık yok — None dönmeli.
        assert!(log.get(1000).is_none());
        assert!(log.get(1).is_none());
    }

    #[test]
    fn entries_from_works_after_compaction() {
        let log = compacted_log();

        let slice = log.entries_from(1100);
        assert_eq!(slice.len(), 100, "lider follower'a entry gönderemiyor");
        assert_eq!(slice[0].index, 1101);
        assert_eq!(slice[0].command, b"cmd-1101");

        // Snapshot sınırından itibaren tüm kalan log.
        assert_eq!(log.entries_from(1000).len(), 200);

        // Snapshot'ın gerisi: normal replikasyon yapılamaz (snapshot gerekir).
        assert!(log.entries_from(999).is_empty());
    }

    #[test]
    fn append_entries_works_after_compaction() {
        let mut log = compacted_log();

        // Follower tutarlılık kontrolü compaction sonrası da geçmeli.
        assert!(
            log.append_entries(1200, 1, vec![]).is_some(),
            "follower tutarlılık kontrolü compaction sonrası başarısız"
        );

        // Yeni entry eklenebilmeli.
        let new_entry = LogEntry {
            term: 2,
            index: 1201,
            command: b"cmd-1201".to_vec(),
        };
        assert!(log.append_entries(1200, 1, vec![new_entry]).is_some());
        assert_eq!(log.last_index(), 1201);
        assert_eq!(log.get(1201).unwrap().command, b"cmd-1201");
    }

    /// Fotoğraf sınırındaki term `get()` ile alınamaz — `term_at()` almalı.
    ///
    /// Lider tam kendi fotoğraf sınırından AppendEntries gönderdiğinde
    /// prev_log_term 0 çıkıyordu; follower gerçek term'i beklediği için
    /// reddediyor, lider next_index'i geri alıp yeniden fotoğraf gönderiyordu.
    /// Sonuç: fotoğrafı alan düğüm hiç yetişemiyor, aynı fotoğraf sonsuza
    /// kadar yeniden aktarılıyordu.
    #[test]
    fn term_at_covers_snapshot_boundary() {
        let log = compacted_log(); // 1..=1200, compact(1000)

        assert_eq!(
            log.get(1000).map(|e| e.term),
            None,
            "get() fotoğrafın kapsadığı index'te None döner"
        );
        assert_eq!(
            log.term_at(1000),
            Some(1),
            "term_at fotoğraf sınırında gerçek term'i vermeli"
        );

        // Sınırın ötesi normal yoldan gelmeli.
        assert_eq!(log.term_at(1001), Some(1));
        // Fotoğrafın İÇİ (sınır değil) hâlâ bilinmiyor.
        assert_eq!(log.term_at(999), None);
    }

    /// Snapshot'sız log'da sınır index 0'dır ve term 0 geçerlidir.
    #[test]
    fn term_at_zero_on_fresh_log() {
        let mut log = RaftLog::new();
        assert_eq!(log.term_at(0), Some(0), "boş log'da prev_index=0 geçerli");
        log.append(3, b"a".to_vec());
        assert_eq!(log.term_at(1), Some(3));
    }

    #[test]
    fn append_entries_at_snapshot_boundary() {
        let mut log = compacted_log();
        // prev_index tam snapshot sınırında — term snapshot_term ile eşleşmeli.
        assert!(
            log.append_entries(1000, 1, vec![]).is_some(),
            "snapshot sınırı kabul edilmeli"
        );
        // Yanlış term reddedilmeli.
        assert!(log.append_entries(1000, 99, vec![]).is_none());
    }

    // -----------------------------------------------------------------------
    // Raft §5.3 regresyon testleri
    //
    // Hata: append_entries, prev_index sonrasını KOŞULSUZ kesip gelen
    // entry'lerin tamamını yeniden ekliyordu. Lider aynı entry'leri yeniden
    // gönderdiğinde (Raft'ta olağan) iki sonuç doğuyordu: her seferinde tüm
    // log dosyası diske yeniden yazılıyor (replikasyon ~19 entry/sn'ye
    // düşüyor, commit ilerlemiyor, sıkıştırma hiç tetiklenmiyor) ve
    // follower'ın zaten onayladığı sonraki entry'ler siliniyordu.
    // -----------------------------------------------------------------------

    /// Aynı entry'ler yeniden gelirse hiçbir şey "yeni" sayılmamalı.
    #[test]
    fn repeated_entries_are_not_reappended() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());
        log.append(1, b"b".to_vec());
        log.append(1, b"c".to_vec());

        // Lider 2 ve 3'ü yeniden gönderiyor (retransmit).
        let repeat = vec![
            LogEntry {
                term: 1,
                index: 2,
                command: b"b".to_vec(),
            },
            LogEntry {
                term: 1,
                index: 3,
                command: b"c".to_vec(),
            },
        ];

        let new_from = log.append_entries(1, 1, repeat).expect("kabul edilmeliydi");

        assert_eq!(
            new_from, 2,
            "iki entry de zaten vardı, hiçbiri yeni sayılmamalıydı"
        );
        assert_eq!(log.last_index(), 3, "log büyümemeliydi");
    }

    /// Gecikmiş/kısa bir AppendEntries, follower'ın SONRAKİ entry'lerini
    /// silmemeli — onaylanmış bir kopyayı yok etmek olurdu.
    #[test]
    fn stale_append_does_not_delete_later_entries() {
        let mut log = RaftLog::new();
        for i in 1..=5u64 {
            log.append(1, format!("e{i}").into_bytes());
        }

        // Gecikmiş mesaj: sadece 2 ve 3'ü taşıyor, 4-5'ten haberi yok.
        let stale = vec![
            LogEntry {
                term: 1,
                index: 2,
                command: b"e2".to_vec(),
            },
            LogEntry {
                term: 1,
                index: 3,
                command: b"e3".to_vec(),
            },
        ];

        log.append_entries(1, 1, stale).expect("kabul edilmeliydi");

        assert_eq!(
            log.last_index(),
            5,
            "gecikmiş mesaj sonraki entry'leri silmemeliydi"
        );
        assert_eq!(log.get(5).unwrap().command, b"e5");
    }

    /// Gerçek çakışma (aynı index, farklı term) hâlâ kesmeli.
    #[test]
    fn real_conflict_still_truncates() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());
        log.append(1, b"eski-b".to_vec());
        log.append(1, b"eski-c".to_vec());

        // Yeni lider term 2 ile index 2'yi farklı içerikle gönderiyor.
        let conflicting = vec![LogEntry {
            term: 2,
            index: 2,
            command: b"yeni-b".to_vec(),
        }];

        let new_from = log
            .append_entries(1, 1, conflicting)
            .expect("kabul edilmeliydi");

        assert_eq!(new_from, 0, "çakışan entry yeni sayılmalı");
        assert_eq!(log.last_index(), 2, "çakışma sonrası kuyruk silinmeliydi");
        assert_eq!(log.get(2).unwrap().command, b"yeni-b");
        assert_eq!(log.get(2).unwrap().term, 2);
    }

    /// Kısmi örtüşme: ilk entry'ler zaten var, sonrakiler yeni.
    #[test]
    fn partial_overlap_appends_only_new_tail() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());
        log.append(1, b"b".to_vec());

        let mixed = vec![
            LogEntry {
                term: 1,
                index: 2,
                command: b"b".to_vec(),
            }, // var
            LogEntry {
                term: 1,
                index: 3,
                command: b"c".to_vec(),
            }, // yeni
            LogEntry {
                term: 1,
                index: 4,
                command: b"d".to_vec(),
            }, // yeni
        ];

        let new_from = log.append_entries(1, 1, mixed).expect("kabul edilmeliydi");

        assert_eq!(new_from, 1, "sadece 2. indeksten itibarası yeni");
        assert_eq!(log.last_index(), 4);
        assert_eq!(log.get(4).unwrap().command, b"d");
    }

    #[test]
    fn append_entries_rejects_index_behind_snapshot() {
        let mut log = compacted_log();
        // Bu follower çok geride — snapshot transferi gerekir, sessizce
        // "başarılı" denmemeli.
        assert!(log.append_entries(500, 1, vec![]).is_none());
    }

    #[test]
    fn compaction_does_not_silently_drop_committed_entries() {
        // Asıl veri kaybı senaryosu: commit edilmiş ama henüz apply edilmemiş
        // entry'ler compaction sonrası buharlaşıyordu.
        let mut log = RaftLog::new();
        for i in 1..=1200u64 {
            log.append(1, format!("cmd-{i}").into_bytes());
        }

        log.commit(1100);
        assert_eq!(log.drain_applied().len(), 1100);

        log.compact(1000);

        log.commit(1200);
        let applied = log.drain_applied();
        assert_eq!(applied.len(), 100, "commit edilmiş entry'ler kayboldu");
        assert_eq!(applied[0].command, b"cmd-1101");
        assert_eq!(applied[99].command, b"cmd-1200");
    }

    #[test]
    fn compact_beyond_log_end_is_noop() {
        let mut log = RaftLog::new();
        log.append(1, b"a".to_vec());
        log.append(1, b"b".to_vec());

        // Log'un ötesini compact etmek hayalet sınır yaratmamalı.
        assert_eq!(log.compact(50), 0);
        assert_eq!(log.snapshot_index(), 0);
        assert_eq!(log.last_index(), 2);
        assert!(log.get(2).is_some());
    }

    // -----------------------------------------------------------------------
    // Gönderim sınırları
    // -----------------------------------------------------------------------

    #[test]
    fn capped_entries_respect_count_limit() {
        let mut log = RaftLog::new();
        for i in 1..=500u64 {
            log.append(1, format!("cmd-{i}").into_bytes());
        }

        let batch = log.entries_from_capped(0, 64, usize::MAX);
        assert_eq!(batch.len(), 64, "sayı sınırı uygulanmadı");
        assert_eq!(batch[0].index, 1);
        assert_eq!(batch[63].index, 64);

        // Bir sonraki tur kaldığı yerden devam etmeli.
        let next = log.entries_from_capped(64, 64, usize::MAX);
        assert_eq!(next[0].index, 65);
    }

    #[test]
    fn capped_entries_respect_byte_limit() {
        let mut log = RaftLog::new();
        for _ in 0..10 {
            log.append(1, vec![0u8; 1000]);
        }

        // 2500 bayt sınırı → 1000 baytlık 2 entry sığar, 3.'sü aşar.
        let batch = log.entries_from_capped(0, usize::MAX, 2500);
        assert_eq!(batch.len(), 2, "bayt sınırı uygulanmadı");
    }

    #[test]
    fn oversized_single_entry_still_sent() {
        // Tek entry sınırı aşsa bile gönderilmeli — aksi hâlde replikasyon
        // kalıcı olarak kilitlenirdi.
        let mut log = RaftLog::new();
        log.append(1, vec![0u8; 10_000]);
        log.append(1, vec![0u8; 10]);

        let batch = log.entries_from_capped(0, usize::MAX, 100);
        assert_eq!(batch.len(), 1, "büyük entry atlanmamalı");
        assert_eq!(batch[0].command.len(), 10_000);
    }

    #[test]
    fn capped_entries_work_after_compaction() {
        let log = compacted_log(); // 1..=1200, compact(1000)
        let batch = log.entries_from_capped(1000, 64, usize::MAX);
        assert_eq!(batch.len(), 64);
        assert_eq!(batch[0].index, 1001, "snapshot sonrası ilk entry yanlış");
    }

    #[test]
    fn uncapped_entries_from_is_unchanged() {
        // entries_from artık capped sürüme delege ediyor — davranışı aynı kalmalı.
        let mut log = RaftLog::new();
        for i in 1..=200u64 {
            log.append(1, format!("cmd-{i}").into_bytes());
        }
        assert_eq!(log.entries_from(0).len(), 200);
        assert_eq!(log.entries_from(150).len(), 50);
        assert!(log.entries_from(200).is_empty());
    }

    #[test]
    fn restore_with_snapshot_meta_reconstructs_indexing() {
        // Node restart: storage'da snapshot sınırı + kalan entry'ler var.
        let source = compacted_log();
        let surviving: Vec<LogEntry> = source.entries_from(1000);
        assert_eq!(surviving.len(), 200);

        let mut restored = RaftLog::new();
        restored.restore_snapshot_meta(1000, 1);
        restored.restore(surviving);

        assert_eq!(restored.last_index(), 1200);
        assert_eq!(restored.get(1200).unwrap().command, b"cmd-1200");
        assert_eq!(restored.entries_from(1199).len(), 1);
        // Snapshot'ın kapsadığı entry'ler zaten uygulanmış sayılır.
        assert_eq!(restored.last_applied(), 1000);
    }
}
