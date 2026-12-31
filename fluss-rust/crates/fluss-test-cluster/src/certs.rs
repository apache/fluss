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

//! Test certificates, generated at run time and written as PEM files.

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DistinguishedName, DnType, IsCa, KeyPair,
    date_time_ymd,
};
use std::path::{Path, PathBuf};

/// The PEM files of a test CA and the certificates it signs. Every key is an unencrypted PKCS#8
/// ECDSA P-256 key, unless the file name says otherwise.
///
/// The server certificate holds only the SAN `DNS:localhost`, so connecting to `127.0.0.1`
/// fails the host name check and connecting to `localhost` passes it.
#[derive(Clone, Debug)]
pub struct TestCertificates {
    dir: PathBuf,
}

impl TestCertificates {
    /// Generates the certificates into `dir`, which is created if missing.
    pub fn generate(dir: &Path) -> Self {
        std::fs::create_dir_all(dir).expect("failed to create the certificate directory");
        let certificates = Self {
            // Canonical, so that a container mounts the directory at the same path. On macOS
            // the temporary directory is behind the `/var` -> `/private/var` link.
            dir: dir
                .canonicalize()
                .expect("failed to resolve the certificate directory"),
        };
        let ca = certificates.write_ca("ca", "Fluss Test CA");
        certificates.write_ca("other-ca", "Unrelated Test CA");

        let mut server = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        server
            .distinguished_name
            .push(DnType::CommonName, "localhost");
        certificates.write_signed("server", server.clone(), &ca);

        server.not_before = date_time_ymd(2000, 1, 1);
        server.not_after = date_time_ymd(2001, 1, 1);
        certificates.write_signed("expired", server, &ca);

        let mut client = CertificateParams::new(Vec::<String>::new()).unwrap();
        client.distinguished_name.push(DnType::CommonName, "alice");
        let key = certificates.write_signed("client", client, &ca);

        // The client rejects a key by its PEM label, so a relabelled PKCS#8 key stands in for a
        // PKCS#1 key, which `rcgen` with `ring` cannot generate.
        let pkcs1 = key
            .serialize_pem()
            .replace("BEGIN PRIVATE KEY", "BEGIN RSA PRIVATE KEY")
            .replace("END PRIVATE KEY", "END RSA PRIVATE KEY");
        certificates.write("client-pkcs1.key", &pkcs1);
        certificates
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The CA that signs the server, client and expired certificates.
    pub fn ca(&self) -> PathBuf {
        self.dir.join("ca.crt")
    }

    /// A CA that signs none of the certificates.
    pub fn other_ca(&self) -> PathBuf {
        self.dir.join("other-ca.crt")
    }

    pub fn server_certificate(&self) -> PathBuf {
        self.dir.join("server.crt")
    }

    pub fn server_key(&self) -> PathBuf {
        self.dir.join("server.key")
    }

    /// A server certificate that expired in 2001.
    pub fn expired_certificate(&self) -> PathBuf {
        self.dir.join("expired.crt")
    }

    pub fn expired_key(&self) -> PathBuf {
        self.dir.join("expired.key")
    }

    /// The client certificate, with subject `CN=alice`.
    pub fn client_certificate(&self) -> PathBuf {
        self.dir.join("client.crt")
    }

    pub fn client_key(&self) -> PathBuf {
        self.dir.join("client.key")
    }

    /// The client key, labelled `RSA PRIVATE KEY` (PKCS#1).
    pub fn client_pkcs1_key(&self) -> PathBuf {
        self.dir.join("client-pkcs1.key")
    }

    fn write_ca(&self, name: &str, common_name: &str) -> CertifiedIssuer<'static, KeyPair> {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        let ca = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
        self.write(&format!("{name}.crt"), &ca.pem());
        ca
    }

    fn write_signed(
        &self,
        name: &str,
        params: CertificateParams,
        ca: &CertifiedIssuer<'static, KeyPair>,
    ) -> KeyPair {
        let key = KeyPair::generate().unwrap();
        let certificate = params.signed_by(&key, ca).unwrap();
        self.write(&format!("{name}.crt"), &certificate.pem());
        self.write(&format!("{name}.key"), &key.serialize_pem());
        key
    }

    fn write(&self, file_name: &str, contents: &str) {
        std::fs::write(self.dir.join(file_name), contents)
            .unwrap_or_else(|e| panic!("failed to write {file_name}: {e}"));
    }
}
