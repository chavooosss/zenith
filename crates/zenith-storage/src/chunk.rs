//! Chunk path helpers and on-disk record layout.

use std::path::{Path, PathBuf};

use zenith_core::ChunkKey;

/// File extension for chunk payload.
pub const DATA_EXT: &str = "data";

/// File extension for chunk metadata JSON.
pub const META_EXT: &str = "meta.json";

/// Returns the directory holding one chunk's files.
/// UUID'nin ilk iki karakteri prefix dizin olarak kullanılır:
/// `<root>/<ab>/<abcd1234-...>/chunk.data`
/// Bu yapı chunk sayısı büyüdükçe dosya sistemi performansını korur.
#[must_use]
pub fn chunk_dir(root: impl AsRef<Path>, key: ChunkKey) -> PathBuf {
    let key_str = key.to_string();
    let prefix = &key_str[..2];
    root.as_ref().join(prefix).join(&key_str)
}

#[must_use]
pub fn data_path(chunk_root: impl AsRef<Path>) -> PathBuf {
    chunk_root.as_ref().join(format!("chunk.{DATA_EXT}"))
}

#[must_use]
pub fn meta_path(chunk_root: impl AsRef<Path>) -> PathBuf {
    chunk_root.as_ref().join(format!("chunk.{META_EXT}"))
}
