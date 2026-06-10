//! Reed-Solomon RS(6,3) erasure coding.
//!
//! Python versiyonundaki `reedsolo` RS(6,3) yapısının Rust karşılığı.
//!
//! - 6 veri shardı + 3 parity shardı = 9 toplam shard
//! - %50 overhead (%33 parity / %66 veri)
//! - 3 node kaybına tolerans (herhangi 6 shard ile orijinal veri kurtarılır)
//!
//! # Kullanım
//!
//! ```rust,ignore
//! let set = ErasureEncoder::encode(data)?;
//! // set.shards: 9 adet Bytes, her biri set.shard_size bayt
//!
//! // Bazı shardlar kayboldu — None ile işaretle:
//! let mut partial: Vec<Option<Bytes>> = set.shards.iter()
//!     .cloned()
//!     .map(Some)
//!     .collect();
//! partial[2] = None; // 2. shard kayıp
//!
//! let recovered = ErasureDecoder::decode(partial, set.original_size, set.shard_size)?;
//! assert_eq!(recovered, data);
//! ```

use bytes::Bytes;
use reed_solomon_erasure::galois_8::ReedSolomon;
use thiserror::Error;

// ---------------------------------------------------------------------------
// Sabitler
// ---------------------------------------------------------------------------

/// Veri shard sayısı.
pub const DATA_SHARDS: usize = 6;
/// Parity shard sayısı.
pub const PARITY_SHARDS: usize = 3;
/// Toplam shard sayısı.
pub const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;

// ---------------------------------------------------------------------------
// Hata tipi
// ---------------------------------------------------------------------------

#[derive(Debug, Error)]
pub enum ErasureError {
    #[error("encode hatası: {0}")]
    Encode(String),
    #[error("decode hatası: {0}")]
    Decode(String),
    #[error("eksik shard sayısı ({missing}) toleransı aşıyor (maks {max})")]
    TooManyMissing { missing: usize, max: usize },
    #[error("shard listesi {expected} eleman içermeli, {actual} bulundu")]
    WrongShardCount { expected: usize, actual: usize },
}

// ---------------------------------------------------------------------------
// ErasureSet
// ---------------------------------------------------------------------------

/// RS(6,3) encode sonucu — 9 shard + metadata.
#[derive(Debug, Clone)]
pub struct ErasureSet {
    /// Orijinal veri boyutu (padding öncesi).
    pub original_size: usize,
    /// Her shard'ın bayt cinsinden boyutu.
    /// Tüm shardlar aynı boyuttadır (veri padding'li).
    pub shard_size: usize,
    /// 9 shard: indeks 0-5 = veri, 6-8 = parity.
    pub shards: Vec<Bytes>,
}

impl ErasureSet {
    /// `index` numaralı shardı döner.
    #[must_use]
    pub fn shard(&self, index: usize) -> &Bytes {
        &self.shards[index]
    }

    /// Verilen index bir veri shardı mı?
    #[must_use]
    pub fn is_data_shard(index: usize) -> bool {
        index < DATA_SHARDS
    }

    /// Verilen index bir parity shardı mı?
    #[must_use]
    pub fn is_parity_shard(index: usize) -> bool {
        index >= DATA_SHARDS
    }

    /// Toplam shard sayısı.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }
}

// ---------------------------------------------------------------------------
// Encoder
// ---------------------------------------------------------------------------

/// RS(6,3) encoder. State'siz — her çağrı bağımsızdır.
#[derive(Debug, Default)]
pub struct ErasureEncoder;

impl ErasureEncoder {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    /// Veriyi 6 veri + 3 parity shardına encode eder.
    ///
    /// Veri `DATA_SHARDS * shard_size` bayta padding'lenir (sıfır byte ile).
    /// Orijinal boyut `ErasureSet::original_size` içinde korunur.
    ///
    /// # Errors
    /// ReedSolomon iç hatası durumunda.
    pub fn encode(&self, data: &[u8]) -> Result<ErasureSet, ErasureError> {
        let original_size = data.len();

        // Shard boyutu: veri 6'ya bölünebilir olmalı.
        // Boş veri için minimum 1 bayt.
        let shard_size = {
            let base = if original_size == 0 { 1 } else { original_size };
            base.div_ceil(DATA_SHARDS)
        };

        // Veriyi padding'le: DATA_SHARDS * shard_size bayta tamamla.
        let padded_len = DATA_SHARDS * shard_size;
        let mut padded = data.to_vec();
        padded.resize(padded_len, 0u8);

        // Veri shardlarını oluştur.
        let mut shard_bufs: Vec<Vec<u8>> = (0..TOTAL_SHARDS)
            .map(|i| {
                if i < DATA_SHARDS {
                    padded[i * shard_size..(i + 1) * shard_size].to_vec()
                } else {
                    vec![0u8; shard_size]
                }
            })
            .collect();

        // Parity shardlarını hesapla.
        let rs = ReedSolomon::new(DATA_SHARDS, PARITY_SHARDS)
            .map_err(|e| ErasureError::Encode(e.to_string()))?;

        rs.encode(&mut shard_bufs)
            .map_err(|e| ErasureError::Encode(e.to_string()))?;

        let shards = shard_bufs.into_iter().map(Bytes::from).collect();

        Ok(ErasureSet {
            original_size,
            shard_size,
            shards,
        })
    }
}

// ---------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------

/// RS(6,3) decoder. State'siz.
#[derive(Debug, Default)]
pub struct ErasureDecoder;

impl ErasureDecoder {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    /// Eksik shardlar ile birlikte orijinal veriyi kurtarır.
    ///
    /// `shards`: `TOTAL_SHARDS` (9) uzunluğunda liste.
    ///   - `Some(bytes)` → mevcut shard
    ///   - `None` → kayıp shard
    ///
    /// En az `DATA_SHARDS` (6) shard mevcut olmalıdır (yani en fazla 3 kayıp).
    ///
    /// # Errors
    /// - `TooManyMissing`: 4 veya daha fazla shard kayıpsa
    /// - `WrongShardCount`: liste 9 elemandan farklıysa
    /// - `Decode`: RS reconstruction hatası
    pub fn decode(
        shards: Vec<Option<Bytes>>,
        original_size: usize,
        shard_size: usize,
    ) -> Result<Bytes, ErasureError> {
        if shards.len() != TOTAL_SHARDS {
            return Err(ErasureError::WrongShardCount {
                expected: TOTAL_SHARDS,
                actual: shards.len(),
            });
        }

        let missing = shards.iter().filter(|s| s.is_none()).count();
        if missing > PARITY_SHARDS {
            return Err(ErasureError::TooManyMissing {
                missing,
                max: PARITY_SHARDS,
            });
        }

        // Option<Bytes> → Option<Vec<u8>> — crate'in beklediği format.
        let mut shard_bufs: Vec<Option<Vec<u8>>> =
            shards.into_iter().map(|s| s.map(|b| b.to_vec())).collect();

        let rs = ReedSolomon::new(DATA_SHARDS, PARITY_SHARDS)
            .map_err(|e| ErasureError::Decode(e.to_string()))?;

        rs.reconstruct(&mut shard_bufs)
            .map_err(|e| ErasureError::Decode(e.to_string()))?;

        // İlk DATA_SHARDS shardını birleştir → padding'li veri.
        let mut recovered = Vec::with_capacity(DATA_SHARDS * shard_size);
        for buf in shard_bufs.into_iter().take(DATA_SHARDS) {
            recovered.extend_from_slice(&buf.unwrap_or_default());
        }

        // Orijinal boyuta kes (padding'i at).
        recovered.truncate(original_size);
        Ok(Bytes::from(recovered))
    }
}

// ---------------------------------------------------------------------------
// Convenience: encode + decode tek seferde
// ---------------------------------------------------------------------------

/// Veriyi encode eder ve `ErasureSet` döner.
///
/// `ErasureEncoder::new().encode(data)` için kısayol.
pub fn encode(data: &[u8]) -> Result<ErasureSet, ErasureError> {
    ErasureEncoder::new().encode(data)
}

/// Eksik shardlardan orijinal veriyi kurtarır.
///
/// `ErasureDecoder::decode(...)` için kısayol.
pub fn decode(
    shards: Vec<Option<Bytes>>,
    original_size: usize,
    shard_size: usize,
) -> Result<Bytes, ErasureError> {
    ErasureDecoder::decode(shards, original_size, shard_size)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_data(data: &[u8]) -> ErasureSet {
        ErasureEncoder::new()
            .encode(data)
            .expect("encode başarısız olmamalı")
    }

    #[test]
    fn encode_produces_nine_shards() {
        let set = encode_data(b"merhaba zenith");
        assert_eq!(set.shard_count(), TOTAL_SHARDS);
        assert_eq!(set.shards.len(), 9);
    }

    #[test]
    fn all_shards_same_size() {
        let set = encode_data(b"tum shardlar ayni boyutta olmali");
        let size = set.shard_size;
        for s in &set.shards {
            assert_eq!(s.len(), size, "shard boyutu tutarsız");
        }
    }

    #[test]
    fn decode_without_loss_roundtrip() {
        let data = b"zenith distributed storage RS(6,3)";
        let set = encode_data(data);
        let shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        let recovered = ErasureDecoder::decode(shards, set.original_size, set.shard_size)
            .expect("decode başarısız olmamalı");
        assert_eq!(recovered.as_ref(), data);
    }

    #[test]
    fn decode_with_one_missing_shard() {
        let data = b"bir shard kayip olsa bile kurtarilmali";
        let set = encode_data(data);
        let mut shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        shards[3] = None; // 3. veri shardı kayıp
        let recovered = ErasureDecoder::decode(shards, set.original_size, set.shard_size)
            .expect("1 kayip ile decode çalışmalı");
        assert_eq!(recovered.as_ref(), data);
    }

    #[test]
    fn decode_with_two_missing_shards() {
        let data = b"iki shard kayip olsa bile kurtarilmali - zenith";
        let set = encode_data(data);
        let mut shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        shards[0] = None; // veri shardı kayıp
        shards[7] = None; // parity shardı kayıp
        let recovered = ErasureDecoder::decode(shards, set.original_size, set.shard_size)
            .expect("2 kayip ile decode çalışmalı");
        assert_eq!(recovered.as_ref(), data);
    }

    #[test]
    fn decode_with_three_missing_shards() {
        let data = b"uc shard kayip olsa bile kurtarilmali - RS(6,3) garantisi";
        let set = encode_data(data);
        let mut shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        shards[1] = None;
        shards[4] = None;
        shards[8] = None; // 3 kayıp — maksimum tolerans
        let recovered = ErasureDecoder::decode(shards, set.original_size, set.shard_size)
            .expect("3 kayip ile decode çalışmalı");
        assert_eq!(recovered.as_ref(), data);
    }

    #[test]
    fn decode_with_four_missing_fails() {
        let data = b"dort shard kayip - kurtarilamaz";
        let set = encode_data(data);
        let mut shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        shards[0] = None;
        shards[1] = None;
        shards[2] = None;
        shards[6] = None; // 4 kayıp — tolerans aşıldı
        let result = ErasureDecoder::decode(shards, set.original_size, set.shard_size);
        assert!(result.is_err(), "4 kayıpla decode hata vermeli");
        assert!(matches!(result, Err(ErasureError::TooManyMissing { .. })));
    }

    #[test]
    fn encode_empty_data() {
        let set = encode_data(b"");
        assert_eq!(set.original_size, 0);
        assert_eq!(set.shard_count(), TOTAL_SHARDS);
        let shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        let recovered = ErasureDecoder::decode(shards, set.original_size, set.shard_size)
            .expect("boş veri decode edilmeli");
        assert!(recovered.is_empty());
    }

    #[test]
    fn encode_large_data() {
        // 1 MB veri
        let data: Vec<u8> = (0..1_048_576).map(|i| (i % 256) as u8).collect();
        let set = encode_data(&data);
        assert_eq!(set.original_size, data.len());

        let mut shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        shards[2] = None; // bir veri shardı kayıp
        shards[7] = None; // bir parity shardı kayıp

        let recovered = ErasureDecoder::decode(shards, set.original_size, set.shard_size)
            .expect("büyük veri 2 kayıpla decode edilmeli");
        assert_eq!(recovered.as_ref(), data.as_slice());
    }

    #[test]
    fn wrong_shard_count_returns_error() {
        let result = ErasureDecoder::decode(
            vec![None; 5], // 9 yerine 5
            100,
            20,
        );
        assert!(matches!(result, Err(ErasureError::WrongShardCount { .. })));
    }

    #[test]
    fn parity_shards_can_be_dropped() {
        // Tüm parity shardları kayıp olsa bile 6 veri shardı yeterli.
        let data = b"sadece veri shardlari ile de cozulur";
        let set = encode_data(data);
        let mut shards: Vec<Option<Bytes>> = set.shards.iter().cloned().map(Some).collect();
        // Tüm parity shardlarını sil (6, 7, 8).
        shards[6] = None;
        shards[7] = None;
        shards[8] = None;
        let recovered = ErasureDecoder::decode(shards, set.original_size, set.shard_size)
            .expect("tüm parity kayıpsa veri shardları yeterli olmalı");
        assert_eq!(recovered.as_ref(), data);
    }
}
