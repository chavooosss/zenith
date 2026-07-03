//! Grid CA — paylaşılan secret'tan deterministik sertifika otoritesi.
//!
//! Gerçek mTLS için ortak bir güven kökü gerekir. Kişisel cihaz grid'inde
//! PKI kurdurmak yerine CA anahtar çifti, node'ların zaten paylaştığı
//! secret'tan (jwt_secret) HKDF ile türetilir: aynı secret'a sahip her node
//! aynı CA'yı üretir, kendi geçici node sertifikasını onunla imzalar ve
//! karşı tarafın sertifikasını ona karşı doğrular.
//!
//! Güvenlik modeli: secret'ı bilen herkes CA anahtarını da bilir — yani
//! "secret = grid üyeliği". Bu, JWT tarafının modeliyle aynıdır ve bilinçli
//! bir tercihtir; PKI istemeyen ev senaryosu için tasarlandı. Kurumsal
//! kullanım `TlsMode::Files` + gerçek CA ile yapılmalı.
//!
//! Determinizm notu: sadece CA *anahtarı* deterministiktir (Ed25519 seed).
//! CA sertifikasının serisi/tarihi node'lar arasında farklı olabilir —
//! doğrulama issuer DN + imza anahtarına baktığından sorun değildir.

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair, PKCS_ED25519,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::RootCertStore;
use zenith_core::{Result, SecurityError, ZenithError};

/// HKDF info etiketi — grid key'den ayrı bir anahtar uzayı.
const CA_HKDF_INFO: &[u8] = b"zenith-grid-ca-v1";

fn ca_err(msg: impl Into<String>) -> ZenithError {
    ZenithError::Security(SecurityError::CertificateInvalid(msg.into()))
}

/// Secret'tan 32 baytlık deterministik Ed25519 seed'i türetir.
fn derive_seed(secret: &str) -> [u8; 32] {
    use ring::hkdf;

    struct Okm32;
    impl hkdf::KeyType for Okm32 {
        fn len(&self) -> usize {
            32
        }
    }

    let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, CA_HKDF_INFO);
    let prk = salt.extract(secret.as_bytes());
    let okm = prk
        .expand(&[CA_HKDF_INFO], Okm32)
        .expect("hkdf expand 32B her zaman geçerli");
    let mut seed = [0u8; 32];
    okm.fill(&mut seed).expect("okm 32B doldurur");
    seed
}

/// Ed25519 seed'ini PKCS#8 v1 DER'e sarar (RFC 8410 şablonu).
fn ed25519_pkcs8_from_seed(seed: &[u8; 32]) -> Vec<u8> {
    // SEQUENCE { version 0, AlgorithmIdentifier{1.3.101.112}, OCTET STRING{OCTET STRING{seed}} }
    let mut der = vec![
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    der.extend_from_slice(seed);
    der
}

/// Paylaşılan secret'tan türetilmiş grid sertifika otoritesi.
pub struct GridCa {
    ca_cert: rcgen::Certificate,
    ca_key: KeyPair,
}

impl std::fmt::Debug for GridCa {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GridCa").finish_non_exhaustive()
    }
}

impl GridCa {
    /// Secret'tan CA türetir — aynı secret her node'da aynı CA'yı verir.
    pub fn derive(secret: &str) -> Result<Self> {
        let seed = derive_seed(secret);
        let pkcs8 = ed25519_pkcs8_from_seed(&seed);
        let ca_key =
            KeyPair::try_from(pkcs8.as_slice()).map_err(|e| ca_err(format!("grid ca key: {e}")))?;

        let mut params = CertificateParams::new(Vec::<String>::new())
            .map_err(|e| ca_err(format!("grid ca params: {e}")))?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, "zenith-grid-ca");
        params.distinguished_name = dn;

        let ca_cert = params
            .self_signed(&ca_key)
            .map_err(|e| ca_err(format!("grid ca self-sign: {e}")))?;

        Ok(Self { ca_cert, ca_key })
    }

    /// Bu node için geçici (ephemeral) anahtar + CA imzalı sertifika üretir.
    ///
    /// Dönen zincir `[node_cert, ca_cert]`; karşı taraf zinciri kendi
    /// türettiği CA köküne karşı doğrular.
    pub fn issue_node_cert(
        &self,
        server_name: &str,
    ) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
        let node_key =
            KeyPair::generate_for(&PKCS_ED25519).map_err(|e| ca_err(format!("node key: {e}")))?;

        let params = CertificateParams::new(vec![server_name.to_string()])
            .map_err(|e| ca_err(format!("node cert params: {e}")))?;
        let cert = params
            .signed_by(&node_key, &self.ca_cert, &self.ca_key)
            .map_err(|e| ca_err(format!("node cert sign: {e}")))?;

        let chain = vec![cert.der().clone(), self.ca_cert.der().clone()];
        let key = PrivateKeyDer::Pkcs8(node_key.serialize_der().into());
        Ok((chain, key))
    }

    /// CA kökünü içeren rustls trust store'u döner.
    pub fn root_store(&self) -> Result<RootCertStore> {
        let mut roots = RootCertStore::empty();
        roots
            .add(self.ca_cert.der().clone())
            .map_err(|e| ca_err(format!("grid ca root: {e}")))?;
        Ok(roots)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_secret_same_ca_key() {
        let a = GridCa::derive("ortak-secret-32-karakter-uzunlukta!").unwrap();
        let b = GridCa::derive("ortak-secret-32-karakter-uzunlukta!").unwrap();
        assert_eq!(
            a.ca_key.public_key_der(),
            b.ca_key.public_key_der(),
            "aynı secret aynı CA anahtarını üretmeli"
        );
    }

    #[test]
    fn different_secret_different_ca_key() {
        let a = GridCa::derive("secret-bir").unwrap();
        let b = GridCa::derive("secret-iki").unwrap();
        assert_ne!(a.ca_key.public_key_der(), b.ca_key.public_key_der());
    }

    #[test]
    fn issues_verifiable_node_cert() {
        let ca = GridCa::derive("test-secret").unwrap();
        let (chain, _key) = ca.issue_node_cert("zenith.local").unwrap();
        assert_eq!(chain.len(), 2, "zincir [node, ca] olmalı");
        // Kök store kurulabiliyor mu?
        let roots = ca.root_store().unwrap();
        assert_eq!(roots.len(), 1);
    }
}
