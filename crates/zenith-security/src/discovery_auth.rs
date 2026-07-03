//! Discovery anonsu kimlik doğrulaması — grid secret ile HMAC-SHA256.
//!
//! UDP discovery anonsları kimliksizdir: LAN'daki herkes "ben buradayım"
//! yayınlayabilir. Kimlik doğrulaması olmadan, grid secret'ı bilmeyen bir
//! node bile cluster roster'ında "alive" görünür (ZENITH-SEC-DISCOVERY —
//! iki-laptop testinde bulundu). Bu modül anonsa grid secret'la türetilmiş
//! bir HMAC etiketi ekler; secret'ı bilmeyenin anonsu doğrulamada düşer.
//!
//! Not: Bu, mTLS'in yerine geçmez — mTLS zaten veri/consensus trafiğini
//! korur. Bu, roster/keşif katmanındaki boşluğu kapatır.

use ring::hmac;

/// Discovery HMAC için grid secret'tan türetilen anahtar etiketi.
const DISCOVERY_HMAC_INFO: &[u8] = b"zenith-discovery-auth-v1";

/// Anons payload'ı için HMAC-SHA256 etiketi üretir (32 bayt).
#[must_use]
pub fn discovery_tag(grid_secret: &str, payload: &[u8]) -> [u8; 32] {
    // Anahtar = HMAC(secret, info) — grid_key HKDF'iyle ayrı bir uzay.
    let key = hmac::Key::new(hmac::HMAC_SHA256, grid_secret.as_bytes());
    let derived = hmac::sign(&key, DISCOVERY_HMAC_INFO);
    let msg_key = hmac::Key::new(hmac::HMAC_SHA256, derived.as_ref());
    let tag = hmac::sign(&msg_key, payload);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

/// Etiketi sabit-zamanlı doğrular.
#[must_use]
pub fn verify_discovery_tag(grid_secret: &str, payload: &[u8], tag: &[u8]) -> bool {
    if tag.len() != 32 {
        return false;
    }
    let key = hmac::Key::new(hmac::HMAC_SHA256, grid_secret.as_bytes());
    let derived = hmac::sign(&key, DISCOVERY_HMAC_INFO);
    let msg_key = hmac::Key::new(hmac::HMAC_SHA256, derived.as_ref());
    // ring::hmac::verify sabit-zamanlı karşılaştırma yapar.
    hmac::verify(&msg_key, payload, tag).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_tag_verifies() {
        let payload = b"discovery-announce-bytes";
        let tag = discovery_tag("ortak-grid-secret", payload);
        assert!(verify_discovery_tag("ortak-grid-secret", payload, &tag));
    }

    #[test]
    fn wrong_secret_fails() {
        let payload = b"discovery-announce-bytes";
        let tag = discovery_tag("dogru-secret", payload);
        assert!(!verify_discovery_tag("yanlis-secret", payload, &tag));
    }

    #[test]
    fn tampered_payload_fails() {
        let tag = discovery_tag("s", b"orijinal");
        assert!(!verify_discovery_tag("s", b"degistirilmis", &tag));
    }

    #[test]
    fn wrong_length_tag_fails() {
        assert!(!verify_discovery_tag("s", b"x", &[0u8; 16]));
    }
}
