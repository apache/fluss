// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Builds the TLS client settings from [`Config`].

use crate::config::Config;
use crate::error::{Error, Result};
use std::sync::Arc;
use tokio_rustls::rustls::client::WebPkiServerVerifier;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::ring;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime,
};
use tokio_rustls::rustls::{
    self, CertificateError, ClientConfig, DigitallySignedStruct, InconsistentKeys, RootCertStore,
    SignatureScheme, version,
};

const PKCS8_LABEL: &str = "PRIVATE KEY";

/// The contents of the configured CA, client certificate and client key files. Not `Debug`, as it
/// holds the private key.
#[derive(Default, PartialEq)]
pub(crate) struct TlsFiles {
    ca: Option<Vec<u8>>,
    certificate: Option<Vec<u8>>,
    key: Option<Vec<u8>>,
}

impl TlsFiles {
    fn read(config: &Config) -> Result<Self> {
        Ok(Self {
            ca: read_file(&config.security_ssl_ca_path, &ca_description(config))?,
            certificate: read_file(
                &config.security_ssl_certificate_path,
                &certificate_description(config),
            )?,
            key: read_file(&config.security_ssl_key_path, &key_description(config))?,
        })
    }

    /// No file is configured: the client trusts the system trust store and sends no client
    /// certificate.
    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Builds the TLS settings shared by all connections of a client, and returns them with the
/// contents of the files they were built from. Reads the certificate and key files, so that a
/// wrong path or file fails when the connection is created.
pub(crate) fn client_config(config: &Config) -> Result<(Arc<ClientConfig>, TlsFiles)> {
    let files = TlsFiles::read(config)?;
    Ok((build(config, &files)?, files))
}

/// Reads the configured files again. Returns `None` when their contents equal `previous`, and
/// new TLS settings when they changed.
pub(crate) fn reload_if_changed(
    config: &Config,
    previous: &TlsFiles,
) -> Result<Option<(Arc<ClientConfig>, TlsFiles)>> {
    reload_if_stable(config, previous, || TlsFiles::read(config))
}

fn reload_if_stable(
    config: &Config,
    previous: &TlsFiles,
    mut read: impl FnMut() -> Result<TlsFiles>,
) -> Result<Option<(Arc<ClientConfig>, TlsFiles)>> {
    let files = read()?;
    if files == *previous {
        return Ok(None);
    }
    if read()? != files {
        log::debug!("The TLS files changed while they were read. Reloading at the next check.");
        return Ok(None);
    }
    Ok(Some((build(config, &files)?, files)))
}

fn build(config: &Config, files: &TlsFiles) -> Result<Arc<ClientConfig>> {
    // `ClientConfig::builder()` panics when both the `ring` and `aws-lc-rs` providers are
    // compiled in and no process-wide default is installed.
    let provider = Arc::new(ring::default_provider());
    let versions = match config.ssl_enabled_protocols().map_err(illegal_argument)? {
        (true, true) => &[&version::TLS12, &version::TLS13][..],
        (true, false) => &[&version::TLS12][..],
        _ => &[&version::TLS13][..],
    };
    let roots = Arc::new(root_certificates(config, files)?);
    let verifier = WebPkiServerVerifier::builder_with_provider(roots, provider.clone())
        .build()
        .map_err(|e| illegal_argument(format!("Failed to build the TLS settings: {e}")))?;
    let verifier: Arc<dyn ServerCertVerifier> = if config.ssl_checks_host_name() {
        verifier
    } else {
        Arc::new(IgnoreHostName(verifier))
    };
    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|e| illegal_argument(format!("Failed to build the TLS settings: {e}")))?
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let tls = match (&files.certificate, &files.key) {
        (Some(certificate_pem), Some(key_pem)) => {
            let certificate_file = certificate_description(config);
            let key_file = key_description(config);
            let chain = read_certificates(certificate_pem, &certificate_file)?;
            let key = read_private_key(key_pem, &key_file)?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| match e {
                    rustls::Error::InconsistentKeys(InconsistentKeys::KeyMismatch) => {
                        illegal_argument(format!(
                            "The private key in the {key_file}, does not belong to the first \
                             certificate in the {certificate_file}. The certificate file must \
                             start with the certificate of this key."
                        ))
                    }
                    e => illegal_argument(format!(
                        "Failed to use the {certificate_file}, and the {key_file}: {e}"
                    )),
                })?
        }
        _ => builder.with_no_client_auth(),
    };
    Ok(Arc::new(tls))
}

fn root_certificates(config: &Config, files: &TlsFiles) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    match &files.ca {
        Some(pem) => {
            let description = ca_description(config);
            let (_, ignored) =
                roots.add_parsable_certificates(read_certificates(pem, &description)?);
            if ignored > 0 {
                log::warn!("Ignored {ignored} invalid certificates of the {description}.");
            }
            if roots.is_empty() {
                return Err(illegal_argument(format!(
                    "The {description}, holds no valid CA certificate."
                )));
            }
        }
        None => {
            let native = rustls_native_certs::load_native_certs();
            for error in &native.errors {
                log::debug!("Failed to load a certificate from the system trust store: {error}");
            }
            let (_, ignored) = roots.add_parsable_certificates(native.certs);
            if ignored > 0 {
                log::debug!("Ignored {ignored} invalid certificates of the system trust store.");
            }
            if roots.is_empty() {
                return Err(illegal_argument(
                    "Found no CA certificate in the system trust store. Set \
                     security_ssl_ca_path to the PEM file of the CA that signs the server \
                     certificates."
                        .to_string(),
                ));
            }
        }
    }
    Ok(roots)
}

fn file_description(kind: &str, path: &Option<String>, option: &str) -> String {
    let path = path.as_deref().unwrap_or_default();
    format!("{kind} file at '{path}', configured by 'security_ssl_{option}_path'")
}

fn ca_description(config: &Config) -> String {
    file_description("CA", &config.security_ssl_ca_path, "ca")
}

fn certificate_description(config: &Config) -> String {
    file_description(
        "client certificate",
        &config.security_ssl_certificate_path,
        "certificate",
    )
}

fn key_description(config: &Config) -> String {
    file_description("client key", &config.security_ssl_key_path, "key")
}

/// Returns `None` when no path is configured.
fn read_file(path: &Option<String>, description: &str) -> Result<Option<Vec<u8>>> {
    path.as_ref()
        .map(std::fs::read)
        .transpose()
        .map_err(|e| illegal_argument(format!("Failed to read the {description}: {e}")))
}

fn read_certificates(pem: &[u8], description: &str) -> Result<Vec<CertificateDer<'static>>> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| {
            illegal_argument(format!(
                "Failed to read the {description}, as PEM certificates: {e}"
            ))
        })?;
    if certificates.is_empty() {
        return Err(illegal_argument(format!(
            "The {description}, holds no certificate."
        )));
    }
    Ok(certificates)
}

/// Reads exactly one unencrypted PKCS#8 key, the only key format the Fluss server accepts.
fn read_private_key(pem: &[u8], description: &str) -> Result<PrivateKeyDer<'static>> {
    // The PEM parser skips sections it does not know, such as `ENCRYPTED PRIVATE KEY`, so the
    // labels are scanned here to name the format that was found.
    let text = String::from_utf8_lossy(pem);
    let key_labels: Vec<&str> = text
        .lines()
        .filter_map(|line| {
            line.trim()
                .strip_prefix("-----BEGIN ")?
                .strip_suffix("-----")
        })
        .filter(|label| label.ends_with(PKCS8_LABEL))
        .collect();
    let key = match key_labels.as_slice() {
        [PKCS8_LABEL] => PrivatePkcs8KeyDer::from_pem_slice(pem).ok(),
        _ => None,
    };
    let Some(key) = key else {
        let found = match key_labels.as_slice() {
            [] => "no PEM private key".to_string(),
            ["RSA PRIVATE KEY"] => "a PKCS#1 key (BEGIN RSA PRIVATE KEY)".to_string(),
            ["EC PRIVATE KEY"] => "a SEC1 key (BEGIN EC PRIVATE KEY)".to_string(),
            ["ENCRYPTED PRIVATE KEY"] => {
                "an encrypted PKCS#8 key (BEGIN ENCRYPTED PRIVATE KEY)".to_string()
            }
            [label] => format!("an incomplete or unsupported key (BEGIN {label})"),
            labels => format!("{} PEM private keys", labels.len()),
        };
        return Err(illegal_argument(format!(
            "The {description}, holds {found}. Only a single unencrypted PKCS#8 key (BEGIN \
             PRIVATE KEY) is supported. Convert the key with 'openssl pkcs8 -topk8 -nocrypt -in \
             <key> -out <new key>'. With cert-manager, set 'privateKey.encoding: PKCS8' on the \
             Certificate."
        )));
    };
    Ok(PrivateKeyDer::Pkcs8(key))
}

fn illegal_argument(message: String) -> Error {
    Error::IllegalArgument { message }
}

/// Verifies the server certificate like [`WebPkiServerVerifier`], except that it accepts a
/// certificate issued for another host name. Used when the endpoint identification algorithm is
/// empty. The verifier checks the host name last, so the chain, expiry and signature checks still
/// apply.
#[derive(Debug)]
struct IgnoreHostName(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for IgnoreHostName {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            result => result,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluss_test_cluster::certs::TestCertificates;
    use std::path::Path;

    fn path(file: impl AsRef<Path>) -> Option<String> {
        Some(file.as_ref().to_string_lossy().into_owned())
    }

    fn mtls_config(certificates: &TestCertificates) -> Config {
        Config {
            security_protocol: "mTLS".to_string(),
            security_ssl_enabled: true,
            security_ssl_ca_path: path(certificates.ca()),
            security_ssl_certificate_path: path(certificates.client_certificate()),
            security_ssl_key_path: path(certificates.client_key()),
            ..Config::default()
        }
    }

    fn error_of(config: &Config) -> String {
        match client_config(config).map(|(tls, _)| tls) {
            Err(Error::IllegalArgument { message }) => message,
            other => panic!("expected an illegal argument, got {other:?}"),
        }
    }

    #[test]
    fn builds_from_ca_file_or_system_trust_store() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let mtls = client_config(&mtls_config(&certificates)).unwrap().0;
        assert!(mtls.client_auth_cert_resolver.has_certs());
        for protocols in ["TLSv1.2", "TLSv1.3", "TLSv1.2,TLSv1.3"] {
            let tls_only = Config {
                security_ssl_certificate_path: None,
                security_ssl_key_path: None,
                security_ssl_enabled_protocols: protocols.to_string(),
                security_ssl_endpoint_identification_algorithm: String::new(),
                ..mtls_config(&certificates)
            };
            assert!(
                !client_config(&tls_only)
                    .unwrap()
                    .0
                    .client_auth_cert_resolver
                    .has_certs()
            );
        }
        let system_trust_store = Config {
            security_ssl_enabled: true,
            ..Config::default()
        };
        // A minimal build image may have no system trust store.
        if let Err(error) = client_config(&system_trust_store) {
            assert!(
                error
                    .to_string()
                    .contains("Found no CA certificate in the system trust store"),
                "{error}"
            );
        }
    }

    #[test]
    fn rejects_missing_and_empty_files() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, "").unwrap();
        let missing = dir.path().join("missing.pem");
        for (config, expected) in [
            (
                Config {
                    security_ssl_ca_path: path(&missing),
                    ..mtls_config(&certificates)
                },
                "Failed to read the CA file at",
            ),
            (
                Config {
                    security_ssl_ca_path: path(&empty),
                    ..mtls_config(&certificates)
                },
                "configured by 'security_ssl_ca_path', holds no certificate.",
            ),
            (
                Config {
                    security_ssl_certificate_path: path(&empty),
                    ..mtls_config(&certificates)
                },
                "configured by 'security_ssl_certificate_path', holds no certificate.",
            ),
            (
                Config {
                    security_ssl_key_path: path(&missing),
                    ..mtls_config(&certificates)
                },
                "Failed to read the client key file at",
            ),
        ] {
            let error = error_of(&config);
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn skips_invalid_certificates_of_ca_file() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let invalid = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        let ca = std::fs::read_to_string(certificates.ca()).unwrap();
        let bundle = dir.path().join("bundle.pem");
        std::fs::write(&bundle, format!("{invalid}{ca}")).unwrap();
        client_config(&Config {
            security_ssl_ca_path: path(&bundle),
            ..mtls_config(&certificates)
        })
        .unwrap();

        let only_invalid = dir.path().join("invalid.pem");
        std::fs::write(&only_invalid, invalid).unwrap();
        let error = error_of(&Config {
            security_ssl_ca_path: path(&only_invalid),
            ..mtls_config(&certificates)
        });
        assert!(error.contains("holds no valid CA certificate"), "{error}");
    }

    #[test]
    fn rejects_key_files_without_exactly_one_pkcs8_key() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let key = std::fs::read_to_string(certificates.client_key()).unwrap();
        let relabel = |label: &str| {
            key.replace("BEGIN PRIVATE KEY", &format!("BEGIN {label}"))
                .replace("END PRIVATE KEY", &format!("END {label}"))
        };
        let certificate_only = std::fs::read_to_string(certificates.client_certificate()).unwrap();
        for (contents, found) in [
            (certificate_only, "holds no PEM private key."),
            (format!("{key}{key}"), "holds 2 PEM private keys."),
            (
                relabel("RSA PRIVATE KEY"),
                "holds a PKCS#1 key (BEGIN RSA PRIVATE KEY).",
            ),
            (
                relabel("EC PRIVATE KEY"),
                "holds a SEC1 key (BEGIN EC PRIVATE KEY).",
            ),
            (
                relabel("ENCRYPTED PRIVATE KEY"),
                "holds an encrypted PKCS#8 key (BEGIN ENCRYPTED PRIVATE KEY).",
            ),
        ] {
            let file = dir.path().join("key.pem");
            std::fs::write(&file, contents).unwrap();
            let error = error_of(&Config {
                security_ssl_key_path: path(&file),
                ..mtls_config(&certificates)
            });
            assert!(error.contains(found), "{error}");
            assert!(
                error.contains("configured by 'security_ssl_key_path'"),
                "{error}"
            );
            assert!(
                error.contains("'openssl pkcs8 -topk8 -nocrypt -in <key> -out <new key>'")
                    && error.contains("'privateKey.encoding: PKCS8'"),
                "{error}"
            );
        }
        let error = error_of(&Config {
            security_ssl_key_path: path(certificates.client_pkcs1_key()),
            ..mtls_config(&certificates)
        });
        assert!(error.contains("PKCS#1"), "{error}");
    }

    #[test]
    fn rejects_key_of_another_certificate() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let error = error_of(&Config {
            security_ssl_key_path: path(certificates.server_key()),
            ..mtls_config(&certificates)
        });
        assert!(
            error.contains("does not belong to the first certificate")
                && error.contains("'security_ssl_key_path'")
                && error.contains("'security_ssl_certificate_path'"),
            "{error}"
        );
    }

    /// Copies the mTLS files into `dir`, so that a test can change them, and returns the config
    /// that points at the copies.
    fn copied_mtls_config(certificates: &TestCertificates, dir: &Path) -> Config {
        let copy = |from: std::path::PathBuf, name: &str| {
            let to = dir.join(name);
            std::fs::copy(from, &to).unwrap();
            path(to)
        };
        Config {
            security_ssl_ca_path: copy(certificates.ca(), "reloaded-ca.pem"),
            security_ssl_certificate_path: copy(certificates.client_certificate(), "reloaded.crt"),
            security_ssl_key_path: copy(certificates.client_key(), "reloaded.key"),
            ..mtls_config(certificates)
        }
    }

    #[test]
    fn reloads_changed_files_only() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let config = copied_mtls_config(&certificates, dir.path());
        let configured = |option: &Option<String>| option.clone().unwrap();
        let (_, files) = client_config(&config).unwrap();
        assert!(!files.is_empty());
        assert!(reload_if_changed(&config, &files).unwrap().is_none());

        std::fs::copy(
            certificates.other_ca(),
            configured(&config.security_ssl_ca_path),
        )
        .unwrap();
        let (_, files) = reload_if_changed(&config, &files)
            .unwrap()
            .expect("a changed CA file must reload");
        assert!(reload_if_changed(&config, &files).unwrap().is_none());

        std::fs::copy(
            certificates.server_certificate(),
            configured(&config.security_ssl_certificate_path),
        )
        .unwrap();
        std::fs::copy(
            certificates.server_key(),
            configured(&config.security_ssl_key_path),
        )
        .unwrap();
        let (tls, files) = reload_if_changed(&config, &files)
            .unwrap()
            .expect("a changed client certificate and key must reload");
        assert!(tls.client_auth_cert_resolver.has_certs());
        assert!(reload_if_changed(&config, &files).unwrap().is_none());
    }

    #[test]
    fn skips_files_that_change_while_they_are_read() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let config = copied_mtls_config(&certificates, dir.path());
        let ca = config.security_ssl_ca_path.clone().unwrap();
        let (_, previous) = client_config(&config).unwrap();
        // The CA file is replaced between the two reads of one check.
        std::fs::copy(certificates.other_ca(), &ca).unwrap();
        let mut reads = 0;
        let reloaded = reload_if_stable(&config, &previous, || {
            reads += 1;
            if reads == 2 {
                std::fs::copy(certificates.ca(), &ca).unwrap();
            }
            TlsFiles::read(&config)
        })
        .unwrap();
        assert!(reloaded.is_none());
        assert_eq!(reads, 2);

        // The files are stable now, and the next check reloads them.
        std::fs::copy(certificates.other_ca(), &ca).unwrap();
        assert!(reload_if_changed(&config, &previous).unwrap().is_some());

        // The first read returns the new certificate with the old key, which do not match.
        let certificate = config.security_ssl_certificate_path.clone().unwrap();
        let key = config.security_ssl_key_path.clone().unwrap();
        std::fs::copy(certificates.server_certificate(), &certificate).unwrap();
        let mut reads = 0;
        let reloaded = reload_if_stable(&config, &previous, || {
            reads += 1;
            if reads == 2 {
                std::fs::copy(certificates.server_key(), &key).unwrap();
            }
            TlsFiles::read(&config)
        })
        .unwrap();
        assert!(reloaded.is_none());
        assert!(reload_if_changed(&config, &previous).unwrap().is_some());
    }

    #[test]
    fn failed_reload_returns_the_error_until_the_files_are_valid() {
        let dir = tempfile::tempdir().unwrap();
        let certificates = TestCertificates::generate(dir.path());
        let config = copied_mtls_config(&certificates, dir.path());
        let ca = config.security_ssl_ca_path.clone().unwrap();
        let key = config.security_ssl_key_path.clone().unwrap();
        let previous = TlsFiles::default();
        for (break_files, expected) in [
            (
                Box::new(|| std::fs::remove_file(&ca).unwrap()) as Box<dyn Fn()>,
                "Failed to read the CA file at",
            ),
            (
                Box::new(|| std::fs::write(&ca, "").unwrap()),
                "configured by 'security_ssl_ca_path', holds no certificate.",
            ),
            (
                Box::new(|| {
                    std::fs::copy(certificates.server_key(), &key)
                        .map(drop)
                        .unwrap()
                }),
                "does not belong to the first certificate",
            ),
        ] {
            break_files();
            match reload_if_changed(&config, &previous) {
                Err(Error::IllegalArgument { message }) => {
                    assert!(message.contains(expected), "{message}")
                }
                Err(other) => panic!("expected an illegal argument, got {other:?}"),
                Ok(_) => panic!("expected an illegal argument, got new TLS settings"),
            }
            std::fs::copy(certificates.ca(), &ca).unwrap();
            std::fs::copy(certificates.client_key(), &key).unwrap();
            assert!(reload_if_changed(&config, &previous).unwrap().is_some());
        }
    }

    #[test]
    fn no_configured_file_is_empty() {
        let config = Config {
            security_ssl_enabled: true,
            ..Config::default()
        };
        assert!(TlsFiles::read(&config).unwrap().is_empty());
    }
}
