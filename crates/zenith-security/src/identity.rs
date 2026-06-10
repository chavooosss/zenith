//! Certificate and private key loading.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls_pemfile::{certs, private_key};
use zenith_core::{Result, SecurityError, ZenithError};

/// Loads a PEM-encoded certificate chain from disk.
pub fn load_certs(path: impl AsRef<Path>) -> Result<Vec<CertificateDer<'static>>> {
    let path = path.as_ref();
    let file = File::open(path).map_err(|e| {
        ZenithError::Security(SecurityError::CertificateInvalid(format!(
            "cannot open cert {}: {e}",
            path.display()
        )))
    })?;
    let mut reader = BufReader::new(file);
    let certs: Vec<_> = certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| {
            ZenithError::Security(SecurityError::CertificateInvalid(format!(
                "parse cert {}: {e}",
                path.display()
            )))
        })?
        .into_iter()
        .map(|c| c.into_owned())
        .collect();
    if certs.is_empty() {
        return Err(ZenithError::Security(SecurityError::CertificateInvalid(
            format!("no certificates in {}", path.display()),
        )));
    }
    Ok(certs)
}

/// Loads the first PEM-encoded private key from disk.
pub fn load_private_key(path: impl AsRef<Path>) -> Result<PrivateKeyDer<'static>> {
    let path = path.as_ref();
    let file = File::open(path).map_err(|e| {
        ZenithError::Security(SecurityError::CertificateInvalid(format!(
            "cannot open key {}: {e}",
            path.display()
        )))
    })?;
    let mut reader = BufReader::new(file);
    private_key(&mut reader)
        .map_err(|e| {
            ZenithError::Security(SecurityError::CertificateInvalid(format!(
                "parse key {}: {e}",
                path.display()
            )))
        })?
        .ok_or_else(|| {
            ZenithError::Security(SecurityError::CertificateInvalid(format!(
                "no private key in {}",
                path.display()
            )))
        })
}
