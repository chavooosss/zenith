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
//! Determinizm notu: sadece CA *anahtarı* deterministiktir (secret'tan
//! türetilen seed). CA sertifikasının serisi/tarihi node'lar arasında farklı
//! olabilir — doğrulama issuer DN + imza anahtarına baktığından sorun değil.
//!
//! İki ayrı kök var, bilerek:
//!
//! - [`GridCa::derive`] — peer transport'u, **Ed25519**. İki uç da rustls.
//! - [`GridCa::derive_api`] — istemci API'si, **ECDSA P-256**. Tarayıcılar ve
//!   Windows'un TLS yığını Ed25519 *imzalı* sertifikaları kabul etmiyor;
//!   zincirin tamamı ECDSA olmak zorunda.

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair,
    PKCS_ECDSA_P256_SHA256, PKCS_ED25519,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::RootCertStore;
use zenith_core::{Result, SecurityError, ZenithError};

/// HKDF info etiketi — grid key'den ayrı bir anahtar uzayı.
const CA_HKDF_INFO: &[u8] = b"zenith-grid-ca-v1";

/// İstemci API'sinin CA'sı için ayrı etiket — peer kökünden bağımsız.
const API_CA_HKDF_INFO: &[u8] = b"zenith-api-ca-v1";

fn ca_err(msg: impl Into<String>) -> ZenithError {
    ZenithError::Security(SecurityError::CertificateInvalid(msg.into()))
}

/// Secret'tan 32 baytlık deterministik seed türetir.
fn derive_seed(secret: &str, info: &[u8]) -> [u8; 32] {
    use ring::hkdf;

    struct Okm32;
    impl hkdf::KeyType for Okm32 {
        fn len(&self) -> usize {
            32
        }
    }

    let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, info);
    let prk = salt.extract(secret.as_bytes());
    let parts = [info];
    let okm = prk
        .expand(&parts, Okm32)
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

/// Secret'tan deterministik P-256 anahtarı türetir.
///
/// HKDF çıktısı geçerli bir eğri skaleri olmayabilir (olasılık 2^-32'den
/// küçük ama sıfır değil); o durumda etiketi sayaçla değiştirip yeniden
/// denenir, böylece türetme her makinede aynı sonucu verir.
fn derive_p256_key(secret: &str, info: &[u8]) -> Result<KeyPair> {
    use p256::pkcs8::EncodePrivateKey;

    for counter in 0u8..8 {
        let mut labelled = info.to_vec();
        labelled.push(counter);
        let seed = derive_seed(secret, &labelled);

        let Ok(sk) = p256::SecretKey::from_slice(&seed) else {
            continue;
        };
        let der = sk
            .to_pkcs8_der()
            .map_err(|e| ca_err(format!("api ca pkcs8: {e}")))?;
        let bytes = der.as_bytes().to_vec();
        return KeyPair::try_from(bytes.as_slice()).map_err(|e| ca_err(format!("api ca key: {e}")));
    }
    Err(ca_err("p256 anahtarı türetilemedi"))
}

impl GridCa {
    /// Peer transport'u için CA — Ed25519.
    ///
    /// Aynı secret her node'da aynı CA'yı verir.
    pub fn derive(secret: &str) -> Result<Self> {
        let seed = derive_seed(secret, CA_HKDF_INFO);
        let pkcs8 = ed25519_pkcs8_from_seed(&seed);
        let ca_key =
            KeyPair::try_from(pkcs8.as_slice()).map_err(|e| ca_err(format!("grid ca key: {e}")))?;
        Self::build(ca_key)
    }

    /// İstemci API'si için CA — ECDSA P-256.
    ///
    /// Neden peer kökünden ayrı: Windows (schannel) ve tarayıcılar Ed25519
    /// **ile imzalanmış** sertifikaları kabul etmiyor. Leaf'i ECDSA yapmak
    /// yetmiyor; sertifikanın kendi imzası CA'dan geldiği için zincirin
    /// tamamı ECDSA olmak zorunda. Aksi hâlde el sıkışma daha ilk adımda
    /// `SEC_E_INVALID_TOKEN` ile düşer — curl bağlanamaz, tarayıcı
    /// "yine de devam et" bile diyemez.
    ///
    /// Peer tarafı Ed25519 kalır: orada iki uç da rustls, sorun yok ve
    /// mevcut kurulumların kökünü değiştirmemek gerekiyor.
    pub fn derive_api(secret: &str) -> Result<Self> {
        Self::build(derive_p256_key(secret, API_CA_HKDF_INFO)?)
    }

    fn build(ca_key: KeyPair) -> Result<Self> {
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
        self.issue_cert_for(&[server_name.to_string()], &PKCS_ED25519)
    }

    /// Tarayıcının kabul edeceği sunucu sertifikası üretir (istemci API'si).
    ///
    /// İki fark var, ikisi de zorunlu:
    ///
    /// 1. **ECDSA P-256, Ed25519 değil.** Tarayıcılar ve Windows'un TLS
    ///    yığını Ed25519 sunucu sertifikalarını desteklemez; leaf Ed25519
    ///    olursa el sıkışma komple reddedilir — kullanıcı "yine de devam et"
    ///    bile diyemez. Peer tarafında bu sorun yok (iki uç da rustls),
    ///    orası Ed25519 kalır.
    /// 2. **Çoklu SAN.** `names` içinde IP'ye çözülebilen girdiler IP SAN'ı,
    ///    geri kalanı DNS SAN'ı olur (ayrımı rcgen yapar). İstemci node'a
    ///    `https://192.168.1.5:9081` gibi bir IP ile bağlanır; sertifikada o
    ///    IP yazmıyorsa doğrulama isim uyuşmazlığından düşer — tek bir DNS
    ///    adı (`zenith.local`) yetmez.
    ///
    /// **Bunu [`GridCa::derive_api`] ile üretilmiş CA'dan çağırın.** Leaf'i
    /// ECDSA yapmak tek başına yetmez: sertifikayı imzalayan CA Ed25519 ise
    /// imza da Ed25519 olur ve el sıkışma yine düşer.
    pub fn issue_browser_cert(
        &self,
        names: &[String],
    ) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
        self.issue_cert_for(names, &PKCS_ECDSA_P256_SHA256)
    }

    fn issue_cert_for(
        &self,
        names: &[String],
        alg: &'static rcgen::SignatureAlgorithm,
    ) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
        if names.is_empty() {
            return Err(ca_err("sertifika için en az bir isim gerekli"));
        }
        let node_key = KeyPair::generate_for(alg).map_err(|e| ca_err(format!("node key: {e}")))?;

        let params = CertificateParams::new(names.to_vec())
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

    /// Sertifikayı rustls'in kendi doğrulayıcısına verir — SAN eşleşmesi
    /// dahil gerçek doğrulama yapar, "üretildi mi" kontrolü değil.
    fn verify_against_ca(ca: &GridCa, chain: &[CertificateDer<'static>], name: &str) -> bool {
        use rustls::client::danger::ServerCertVerifier;
        use rustls::pki_types::{ServerName, UnixTime};
        use std::sync::Arc;

        crate::tls::install_crypto_provider();
        let verifier =
            rustls::client::WebPkiServerVerifier::builder(Arc::new(ca.root_store().unwrap()))
                .build()
                .unwrap();
        verifier
            .verify_server_cert(
                &chain[0],
                &chain[1..],
                &ServerName::try_from(name.to_string()).unwrap(),
                &[],
                UnixTime::now(),
            )
            .is_ok()
    }

    #[test]
    fn browser_cert_is_valid_for_ip_address() {
        // Panel/CLI node'a LAN IP'siyle bağlanır. IP SAN yoksa rustls
        // bunu isim uyuşmazlığından reddeder.
        let ca = GridCa::derive("test-secret").unwrap();
        let names = vec![
            "zenith.local".to_string(),
            "127.0.0.1".to_string(),
            "192.168.1.5".to_string(),
        ];
        let (chain, _key) = ca.issue_browser_cert(&names).unwrap();

        assert!(
            verify_against_ca(&ca, &chain, "192.168.1.5"),
            "LAN IP'si doğrulanmalı"
        );
        assert!(
            verify_against_ca(&ca, &chain, "127.0.0.1"),
            "loopback doğrulanmalı"
        );
        assert!(
            verify_against_ca(&ca, &chain, "zenith.local"),
            "grid adı doğrulanmalı"
        );
        assert!(
            !verify_against_ca(&ca, &chain, "10.0.0.9"),
            "listede olmayan adres reddedilmeli"
        );
    }

    #[test]
    fn api_ca_is_deterministic_and_separate_from_peer_ca() {
        let a = GridCa::derive_api("ortak-secret-32-karakter-uzunlukta!").unwrap();
        let b = GridCa::derive_api("ortak-secret-32-karakter-uzunlukta!").unwrap();
        assert_eq!(
            a.ca_key.public_key_der(),
            b.ca_key.public_key_der(),
            "aynı secret aynı API CA'sını üretmeli — istemci kökü türetebilmeli"
        );

        let peer = GridCa::derive("ortak-secret-32-karakter-uzunlukta!").unwrap();
        assert_ne!(
            a.ca_key.public_key_der(),
            peer.ca_key.public_key_der(),
            "API kökü peer kökünden ayrı olmalı"
        );
    }

    #[test]
    fn api_chain_contains_no_ed25519_signature() {
        // Bu testin sebebi gerçek bir arıza: leaf ECDSA olmasına rağmen CA
        // Ed25519 imzaladığı için Windows/schannel el sıkışmayı
        // SEC_E_INVALID_TOKEN ile reddediyordu — curl bağlanamıyor,
        // tarayıcı istisna bile ekleyemiyordu. Zincirin HER İKİ
        // sertifikası da Ed25519'dan tamamen arınmış olmalı.
        const OID_ED25519: &[u8] = &[0x2b, 0x65, 0x70];

        let ca = GridCa::derive_api("test-secret").unwrap();
        let (chain, _) = ca
            .issue_browser_cert(&["zenith.local".to_string(), "127.0.0.1".to_string()])
            .unwrap();

        for (i, cert) in chain.iter().enumerate() {
            assert!(
                !cert
                    .as_ref()
                    .windows(OID_ED25519.len())
                    .any(|w| w == OID_ED25519),
                "zincirdeki {i}. sertifikada Ed25519 var — tarayıcı/schannel bağlanamaz"
            );
        }

        // Zincir hâlâ doğrulanabilir olmalı.
        assert!(verify_against_ca(&ca, &chain, "127.0.0.1"));
    }

    #[test]
    fn browser_cert_uses_ecdsa_not_ed25519() {
        // Chrome/Firefox Ed25519 sunucu sertifikasıyla el sıkışmayı komple
        // reddeder — kullanıcı istisna bile ekleyemez. Leaf'in ECDSA P-256
        // olduğunu SPKI'daki algoritma OID'inden doğruluyoruz.
        const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
        const OID_ED25519: &[u8] = &[0x2b, 0x65, 0x70];

        let ca = GridCa::derive("test-secret").unwrap();
        let (chain, _) = ca
            .issue_browser_cert(&["zenith.local".to_string()])
            .unwrap();
        let leaf = chain[0].as_ref();

        assert!(
            leaf.windows(OID_EC_PUBLIC_KEY.len())
                .any(|w| w == OID_EC_PUBLIC_KEY),
            "tarayıcı sertifikası ECDSA olmalı"
        );

        let (node_chain, _) = ca.issue_node_cert("zenith.local").unwrap();
        assert!(
            node_chain[0]
                .as_ref()
                .windows(OID_ED25519.len())
                .any(|w| w == OID_ED25519),
            "peer sertifikası Ed25519 kalmalı"
        );
    }

    #[test]
    fn empty_name_list_is_rejected() {
        let ca = GridCa::derive("test-secret").unwrap();
        assert!(ca.issue_browser_cert(&[]).is_err());
    }
}
