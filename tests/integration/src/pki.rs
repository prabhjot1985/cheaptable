//! A throwaway internal CA for mutual-TLS tests.

use std::sync::Arc;

use cheaptable_net::{DEFAULT_SERVER_NAME, InternalTls};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};

pub struct TestCa {
    pub ca_pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl TestCa {
    pub fn new(name: &str) -> Self {
        let key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        p.distinguished_name.push(DnType::CommonName, name);
        let ca = p.self_signed(&key).unwrap();
        Self {
            ca_pem: ca.pem(),
            issuer: Issuer::new(p, key),
        }
    }

    /// `(certificate, key)` PEM naming `san`.
    pub fn leaf(&self, san: &str) -> (String, String) {
        let key = KeyPair::generate().unwrap();
        let p = CertificateParams::new(vec![san.to_owned()]).unwrap();
        let c = p.signed_by(&key, &self.issuer).unwrap();
        (c.pem(), key.serialize_pem())
    }

    /// An internal identity signed by this CA.
    pub fn tls(&self) -> Arc<InternalTls> {
        let (c, k) = self.leaf(DEFAULT_SERVER_NAME);
        Arc::new(
            InternalTls::from_pem(
                self.ca_pem.as_bytes(),
                c.as_bytes(),
                k.as_bytes(),
                DEFAULT_SERVER_NAME,
            )
            .unwrap(),
        )
    }
}
