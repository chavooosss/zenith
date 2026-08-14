//! `rustls` server/client configuration builders.

use std::sync::Arc;

use rcgen::{generate_simple_self_signed, CertifiedKey};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use zenith_core::{Result, SecurityError, ZenithError};

use crate::config::{TlsConfig, TlsMode};
use crate::identity::{load_certs, load_private_key};

/// Installs the ring crypto provider (idempotent for the process).
pub fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[derive(Debug)]
struct DevServerVerifier;

impl ServerCertVerifier for DevServerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ED25519,
            SignatureScheme::RSA_PSS_SHA256,
        ]
    }
}

fn dev_certified_key() -> Result<CertifiedKey> {
    let subject = vec!["zenith.local".into()];
    generate_simple_self_signed(subject).map_err(|e| {
        ZenithError::Security(SecurityError::CertificateInvalid(format!(
            "dev cert generation failed: {e}"
        )))
    })
}

fn load_material(
    config: &TlsConfig,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    match &config.mode {
        TlsMode::Disabled => Err(ZenithError::Security(SecurityError::Encryption(
            "tls disabled".into(),
        ))),
        TlsMode::Dev => {
            let CertifiedKey { cert, key_pair } = dev_certified_key()?;
            let cert_der = cert.der().clone();
            let key_der = PrivateKeyDer::Pkcs8(key_pair.serialize_der().into());
            Ok((vec![cert_der], key_der))
        }
        TlsMode::Files {
            cert_path,
            key_path,
            ..
        } => {
            let certs = load_certs(cert_path)?;
            let key = load_private_key(key_path)?;
            Ok((certs, key))
        }
    }
}

/// Builds a `rustls` server configuration.
pub fn build_server_config(config: &TlsConfig) -> Result<Arc<ServerConfig>> {
    install_crypto_provider();
    let (certs, key) = load_material(config)?;

    let server =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(map_tls_error)?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(map_tls_error)?;

    Ok(Arc::new(server))
}

/// Builds a `rustls` client configuration.
pub fn build_client_config(config: &TlsConfig) -> Result<Arc<ClientConfig>> {
    install_crypto_provider();

    let builder =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(map_tls_error)?;

    let client = match &config.mode {
        TlsMode::Disabled => {
            return Err(ZenithError::Security(SecurityError::Encryption(
                "tls disabled".into(),
            )));
        }
        TlsMode::Dev => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(DevServerVerifier))
            .with_no_client_auth(),
        TlsMode::Files {
            ca_path: Some(ca), ..
        } => {
            let mut roots = RootCertStore::empty();
            for cert in load_certs(ca)? {
                roots.add(cert).map_err(|e| {
                    ZenithError::Security(SecurityError::CertificateInvalid(e.to_string()))
                })?;
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        TlsMode::Files { ca_path: None, .. } => {
            let (certs, _) = load_material(config)?;
            let mut roots = RootCertStore::empty();
            if let Some(leaf) = certs.into_iter().next() {
                roots.add(leaf).map_err(|e| {
                    ZenithError::Security(SecurityError::CertificateInvalid(e.to_string()))
                })?;
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
    };

    Ok(Arc::new(client))
}

fn map_tls_error(e: rustls::Error) -> ZenithError {
    ZenithError::Security(SecurityError::TlsHandshakeFailed {
        peer: "local".into(),
        reason: e.to_string(),
    })
}

/// QUIC ALPN protokolü — iki taraf da bunu konuşmalı.
pub const QUIC_ALPN: &[u8] = b"zenith";

/// QUIC için rustls server config — TLS 1.3-only + ALPN.
///
/// QUIC, TLS 1.3 zorunlu kılar; TCP tarafındaki config TLS 1.2 de
/// içerdiğinden quinn'e verilemez. `TlsMode::Disabled` da kabul edilir:
/// QUIC her zaman şifrelidir, bu modda geçici self-signed sertifika
/// üretilir (dev ile aynı malzeme).
///
/// `grid_secret` verilirse **gerçek mTLS** kurulur: node sertifikası
/// secret'tan türetilen grid CA'sıyla imzalanır ve istemciden de aynı
/// CA'nın imzaladığı sertifika istenir — secret'ı bilmeyen bağlanamaz.
pub fn build_quic_server_config(
    config: &TlsConfig,
    grid_secret: Option<&str>,
) -> Result<Arc<ServerConfig>> {
    install_crypto_provider();

    let builder =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(map_tls_error)?;

    let mut server = if let Some(secret) = grid_secret {
        let ca = crate::grid_ca::GridCa::derive(secret)?;
        let (chain, key) = ca.issue_node_cert(&config.server_name)?;
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(ca.root_store()?))
            .build()
            .map_err(|e| {
                ZenithError::Security(SecurityError::CertificateInvalid(format!(
                    "client verifier: {e}"
                )))
            })?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)
            .map_err(map_tls_error)?
    } else {
        let (certs, key) = match &config.mode {
            TlsMode::Disabled => {
                let CertifiedKey { cert, key_pair } = dev_certified_key()?;
                (
                    vec![cert.der().clone()],
                    PrivateKeyDer::Pkcs8(key_pair.serialize_der().into()),
                )
            }
            _ => load_material(config)?,
        };
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(map_tls_error)?
    };
    server.alpn_protocols = vec![QUIC_ALPN.to_vec()];

    Ok(Arc::new(server))
}

/// QUIC için rustls client config — TLS 1.3-only + ALPN.
///
/// `grid_secret` verilirse gerçek mTLS: sunucu sertifikası grid CA'sına
/// karşı doğrulanır ve bizim CA imzalı istemci sertifikamız sunulur.
/// Verilmezse: `Disabled`/`Dev` modlarında doğrulama atlanır (self-signed),
/// `Files` modunda CA doğrulaması yapılır.
pub fn build_quic_client_config(
    config: &TlsConfig,
    grid_secret: Option<&str>,
) -> Result<Arc<ClientConfig>> {
    install_crypto_provider();

    let builder =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(map_tls_error)?;

    if let Some(secret) = grid_secret {
        let ca = crate::grid_ca::GridCa::derive(secret)?;
        let (chain, key) = ca.issue_node_cert(&config.server_name)?;
        let mut client = builder
            .with_root_certificates(ca.root_store()?)
            .with_client_auth_cert(chain, key)
            .map_err(map_tls_error)?;
        client.alpn_protocols = vec![QUIC_ALPN.to_vec()];
        return Ok(Arc::new(client));
    }

    let mut client = match &config.mode {
        TlsMode::Disabled | TlsMode::Dev => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(DevServerVerifier))
            .with_no_client_auth(),
        TlsMode::Files {
            ca_path: Some(ca), ..
        } => {
            let mut roots = RootCertStore::empty();
            for cert in load_certs(ca)? {
                roots.add(cert).map_err(|e| {
                    ZenithError::Security(SecurityError::CertificateInvalid(e.to_string()))
                })?;
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        TlsMode::Files { ca_path: None, .. } => {
            let (certs, _) = load_material(config)?;
            let mut roots = RootCertStore::empty();
            if let Some(leaf) = certs.into_iter().next() {
                roots.add(leaf).map_err(|e| {
                    ZenithError::Security(SecurityError::CertificateInvalid(e.to_string()))
                })?;
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
    };
    client.alpn_protocols = vec![QUIC_ALPN.to_vec()];

    Ok(Arc::new(client))
}

/// İstemci-node HTTP API'sinin duyurduğu ALPN protokolleri.
///
/// **Yalnızca HTTP/1.1 — buraya `h2` EKLEMEYİN.** Sunucu axum'un varsayılan
/// özellikleriyle derleniyor ve orada `http2` kapalı. ALPN'de `h2` duyurmak
/// sunucunun konuşamadığı bir protokolü vaat etmek olur: tarayıcı HTTP/2'yi
/// seçer, el sıkışma tamamlanır, sonra bağlantı sessizce kopar
/// (Chrome'da `ERR_CONNECTION_ABORTED`).
///
/// Bu hata bir kez yaşandı ve `curl` ile yakalanamadı — Windows'un curl'ü
/// HTTP/2 desteklemediği için ALPN'de hiç `h2` istemiyor, sorunu yalnızca
/// gerçek tarayıcı gösterdi. HTTP/2 istenirse önce zenith-api'nin axum
/// bağımlılığına `http2` özelliği eklenmeli.
const API_ALPN: [&[u8]; 1] = [b"http/1.1"];

/// Bu makineye ulaşmak için kullanılabilecek isim ve adreslerin listesi.
///
/// Sertifika SAN'ına hepsi girer: istemci node'a hangi adresle bağlanırsa
/// bağlansın (`localhost`, LAN IP'si, grid adı) doğrulama isim
/// uyuşmazlığına takılmasın. Arayüz adresleri okunamazsa sabit isimlerle
/// devam edilir — sertifika üretimi bu yüzden başarısız olmamalı.
#[must_use]
pub fn api_san_names(server_name: &str) -> Vec<String> {
    let mut names = vec![
        server_name.to_string(),
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ];
    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        for iface in ifaces {
            let ip = iface.ip().to_string();
            if !names.contains(&ip) {
                names.push(ip);
            }
        }
    }
    names
}

/// İstemci-node HTTP API'si (panel, CLI, curl) için rustls server config.
///
/// Peer transport'unun aksine burada **istemci sertifikası istenmez**:
/// karşı taraf tarayıcı ya da `curl` olabilir, onlar grid sertifikası
/// sunamaz. Kimlik doğrulama API'nin kendi JWT katmanında kalır; TLS'in
/// buradaki işi operator token'ını ve dosya içeriğini ağda açıkta
/// bırakmamak.
///
/// Sertifika `grid_secret`'tan türetilir, yani ayrıca dosya dağıtmak
/// gerekmez: aynı secret'ı bilen istemci sunucuyu doğrulayabilir.
pub fn build_api_server_config(grid_secret: &str, server_name: &str) -> Result<Arc<ServerConfig>> {
    install_crypto_provider();

    let ca = crate::grid_ca::GridCa::derive_api(grid_secret)?;
    let (chain, key) = ca.issue_browser_cert(&api_san_names(server_name))?;

    let mut server =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(map_tls_error)?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(map_tls_error)?;
    server.alpn_protocols = API_ALPN.iter().map(|p| p.to_vec()).collect();

    Ok(Arc::new(server))
}

/// İstemci-node API'sine bağlanan istemciler (CLI) için rustls client config.
///
/// Sunucuyu `grid_secret`'tan türetilen CA köküne karşı doğrular. İstemci
/// sertifikası sunulmaz — sunucu da istemiyor.
pub fn build_api_client_config(grid_secret: &str) -> Result<Arc<ClientConfig>> {
    install_crypto_provider();

    let ca = crate::grid_ca::GridCa::derive_api(grid_secret)?;
    let client =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(map_tls_error)?
            .with_root_certificates(ca.root_store()?)
            .with_no_client_auth();

    Ok(Arc::new(client))
}

/// Parses the configured server name for SNI.
pub fn server_name(config: &TlsConfig) -> Result<ServerName<'static>> {
    if config.server_name.is_empty() {
        return Err(ZenithError::Security(SecurityError::CertificateInvalid(
            "empty server name".into(),
        )));
    }
    ServerName::try_from(config.server_name.clone()).map_err(|e| {
        ZenithError::Security(SecurityError::CertificateInvalid(format!(
            "invalid server name: {e}"
        )))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_alpn_never_promises_http2() {
        // Sunucu axum'un varsayilan ozellikleriyle derleniyor, orada http2
        // kapali. ALPN'de `h2` duyurmak konusamadigimiz bir protokolu vaat
        // etmek olur: tarayici onu secer, el sikisma biter, baglanti hemen
        // kopar. Bu yasandi ve curl ile yakalanamadi.
        let cfg = build_api_server_config("test-secret", "zenith.local").unwrap();
        assert_eq!(
            cfg.alpn_protocols,
            vec![b"http/1.1".to_vec()],
            "API ALPN'i yalnizca HTTP/1.1 duyurmali"
        );
    }

    #[test]
    fn api_san_names_include_loopback_and_given_name() {
        let names = api_san_names("zenith.local");
        assert!(names.contains(&"zenith.local".to_string()));
        assert!(names.contains(&"localhost".to_string()));
        assert!(names.contains(&"127.0.0.1".to_string()));
    }
}
