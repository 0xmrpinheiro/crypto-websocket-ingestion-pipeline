use anyhow::Context;
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use rustls::{ClientConfig, RootCertStore};
use std::path::Path;
use std::sync::Arc;

/// Make `aws-lc-rs` the process-wide rustls provider.
///
/// [`client_config`] names the provider explicitly and does not need this. It is
/// a second guard for any rustls use that relies on the process default, which
/// panics when no provider is installed.
pub fn install_crypto_provider() {
    // An error only means that a provider is already installed.
    let _ = default_provider().install_default();
}

/// TLS settings for `wss://`: the Mozilla roots, plus the certificates in
/// `extra_ca` (a PEM file) when it is given.
pub fn client_config(extra_ca: Option<&Path>) -> anyhow::Result<ClientConfig> {
    Ok(ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(trusted_roots(extra_ca)?)
        .with_no_client_auth())
}

fn trusted_roots(extra_ca: Option<&Path>) -> anyhow::Result<RootCertStore> {
    let mut roots = RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };

    if let Some(path) = extra_ca {
        let context = || format!("cannot read CA certificates from {}", path.display());
        let mut added = 0;
        for certificate in CertificateDer::pem_file_iter(path).with_context(context)? {
            roots.add(certificate.with_context(context)?).with_context(context)?;
            added += 1;
        }
        anyhow::ensure!(added > 0, "no certificate found in {}", path.display());
    }

    Ok(roots)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_without_a_process_default_provider() {
        assert!(client_config(None).is_ok());
    }

    #[test]
    fn extra_certificates_are_added_to_the_built_in_ones() {
        let path = std::env::temp_dir().join(format!("extra-ca-{}.pem", std::process::id()));
        let extra = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        std::fs::write(&path, extra.cert.pem()).unwrap();

        let roots = trusted_roots(Some(&path)).unwrap();

        std::fs::remove_file(&path).unwrap();
        assert_eq!(roots.len(), webpki_roots::TLS_SERVER_ROOTS.len() + 1);
    }

    #[test]
    fn reports_a_missing_ca_file() {
        let error = client_config(Some(Path::new("does-not-exist.pem"))).unwrap_err();
        assert!(error.to_string().contains("does-not-exist.pem"));
    }
}
