//! Internal transport between CheapTable processes (spec §8.2): the node's
//! and controller's listeners, and the gRPC channels between them (controller
//! to node, node to node for replication and fencing).
//!
//! With [`InternalTls`] every connection is mutual TLS: the server presents
//! its certificate and requires one from the client, both signed by the
//! cluster's internal CA. Certificates name the service, not the host
//! (`server_name`, default `cheaptable.internal`): peers are addressed by IP
//! and port, so the name every internal certificate carries is checked
//! instead. Without it everything is plain text (tests, a single trusted host).

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use rustls::RootCertStore;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

/// The name internal certificates carry, unless configured otherwise.
pub const DEFAULT_SERVER_NAME: &str = "cheaptable.internal";

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// In-flight requests get this long to finish after shutdown starts.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("reading {path}: {source}")]
    Read { path: PathBuf, source: io::Error },
    #[error("{what}: {message}")]
    Pem { what: &'static str, message: String },
    #[error("TLS configuration: {0}")]
    Config(String),
}

/// PEM files of one process's internal identity.
#[derive(Debug, Clone)]
pub struct TlsFiles {
    /// The internal CA: peers' certificates must chain to it.
    pub ca: PathBuf,
    /// This process's certificate (chain), presented as server and client.
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// Command-line flags for a process's internal identity. All three files,
/// or none (plain text).
#[derive(Debug, Clone, Default, clap::Args)]
pub struct TlsArgs {
    /// Internal CA certificate (PEM): peers must present certificates it signed.
    #[arg(long, env = "CT_TLS_CA", requires_all = ["tls_cert", "tls_key"])]
    pub tls_ca: Option<PathBuf>,
    /// This process's certificate (PEM), carrying `--tls-server-name`.
    #[arg(long, env = "CT_TLS_CERT", requires = "tls_ca")]
    pub tls_cert: Option<PathBuf>,
    #[arg(long, env = "CT_TLS_KEY", requires = "tls_ca")]
    pub tls_key: Option<PathBuf>,
    /// The name every internal certificate carries.
    #[arg(long, env = "CT_TLS_SERVER_NAME", default_value = DEFAULT_SERVER_NAME)]
    pub tls_server_name: String,
}

impl TlsArgs {
    pub fn load(&self) -> Result<Option<Arc<InternalTls>>, TlsError> {
        match (&self.tls_ca, &self.tls_cert, &self.tls_key) {
            (Some(ca), Some(cert), Some(key)) => {
                let name = if self.tls_server_name.is_empty() {
                    DEFAULT_SERVER_NAME
                } else {
                    &self.tls_server_name
                };
                InternalTls::load(
                    &TlsFiles {
                        ca: ca.clone(),
                        cert: cert.clone(),
                        key: key.clone(),
                    },
                    name,
                )
                .map(Some)
            }
            (None, None, None) => Ok(None),
            _ => Err(TlsError::Config(
                "--tls-ca, --tls-cert and --tls-key go together".into(),
            )),
        }
    }
}

/// Mutual TLS for internal traffic.
#[derive(Clone)]
pub struct InternalTls {
    server: Arc<rustls::ServerConfig>,
    client: ClientTlsConfig,
    server_name: String,
}

impl std::fmt::Debug for InternalTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InternalTls")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

fn read(path: &Path) -> Result<Vec<u8>, TlsError> {
    std::fs::read(path).map_err(|source| TlsError::Read {
        path: path.to_owned(),
        source,
    })
}

fn pem_err(what: &'static str) -> impl Fn(rustls_pki_types::pem::Error) -> TlsError {
    move |e| TlsError::Pem {
        what,
        message: e.to_string(),
    }
}

impl InternalTls {
    pub fn load(files: &TlsFiles, server_name: &str) -> Result<Arc<Self>, TlsError> {
        Self::from_pem(
            &read(&files.ca)?,
            &read(&files.cert)?,
            &read(&files.key)?,
            server_name,
        )
        .map(Arc::new)
    }

    pub fn from_pem(
        ca: &[u8],
        cert: &[u8],
        key: &[u8],
        server_name: &str,
    ) -> Result<Self, TlsError> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut roots = RootCertStore::empty();
        for c in CertificateDer::pem_slice_iter(ca) {
            roots
                .add(c.map_err(pem_err("CA certificate"))?)
                .map_err(|e| TlsError::Config(format!("CA certificate: {e}")))?;
        }
        if roots.is_empty() {
            return Err(TlsError::Config("no CA certificate".into()));
        }
        let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert)
            .collect::<Result<_, _>>()
            .map_err(pem_err("certificate"))?;
        if chain.is_empty() {
            return Err(TlsError::Config("no certificate".into()));
        }
        let private = PrivateKeyDer::from_pem_slice(key).map_err(pem_err("private key"))?;
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
                .build()
                .map_err(|e| TlsError::Config(e.to_string()))?;
        let mut server = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| TlsError::Config(e.to_string()))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, private)
            .map_err(|e| TlsError::Config(e.to_string()))?;
        server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let client = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .identity(Identity::from_pem(cert, key))
            .domain_name(server_name);
        Ok(Self {
            server: Arc::new(server),
            client,
            server_name: server_name.to_owned(),
        })
    }

    pub fn server_name(&self) -> &str {
        &self.server_name
    }

    pub fn server_config(&self) -> Arc<rustls::ServerConfig> {
        Arc::clone(&self.server)
    }
}

/// `http(s)://<addr>` for a peer's `host:port` (a scheme in `addr` is replaced).
pub fn url(addr: &str, tls: Option<&InternalTls>) -> String {
    let bare = addr.split_once("://").map_or(addr, |(_, a)| a);
    let scheme = if tls.is_some() { "https" } else { "http" };
    format!("{scheme}://{bare}")
}

/// A gRPC endpoint for a peer's `host:port`, with mutual TLS when configured.
pub fn endpoint(
    addr: &str,
    tls: Option<&InternalTls>,
) -> Result<Endpoint, tonic::transport::Error> {
    let e = Endpoint::from_shared(url(addr, tls))?;
    match tls {
        Some(t) => e.tls_config(t.client.clone()),
        None => Ok(e),
    }
}

/// Serves `router` on `listener` until `shutdown` resolves, then lets
/// in-flight requests finish. HTTP/1.1 and HTTP/2 (h2c, or ALPN `h2` over TLS).
pub async fn serve(
    listener: TcpListener,
    router: axum::Router,
    tls: Option<Arc<InternalTls>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let Some(tls) = tls else {
        return axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .await;
    };
    let acceptor = TlsAcceptor::from(tls.server_config());
    let graceful = hyper_util::server::graceful::GracefulShutdown::new();
    let builder = auto::Builder::new(TokioExecutor::new());
    tokio::pin!(shutdown);
    loop {
        let (tcp, peer) = tokio::select! {
            r = listener.accept() => match r {
                Ok(c) => c,
                Err(e) => {
                    // Out of descriptors and the like: back off, keep serving.
                    tracing::warn!(error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
            _ = &mut shutdown => break,
        };
        let _ = tcp.set_nodelay(true);
        let acceptor = acceptor.clone();
        let router = router.clone();
        let builder = builder.clone();
        let watcher = graceful.watcher();
        tokio::spawn(async move {
            let stream = match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    tracing::debug!(%peer, error = %e, "TLS handshake refused");
                    return;
                }
                Err(_) => {
                    tracing::debug!(%peer, "TLS handshake timed out");
                    return;
                }
            };
            let svc = TowerToHyperService::new(router);
            let conn = builder.serve_connection_with_upgrades(TokioIo::new(stream), svc);
            if let Err(e) = watcher.watch(conn.into_owned()).await {
                tracing::debug!(%peer, error = %e, "connection ended");
            }
        });
    }
    drop(listener);
    if tokio::time::timeout(DRAIN_TIMEOUT, graceful.shutdown())
        .await
        .is_err()
    {
        tracing::warn!("connections still open after the drain timeout; closing them");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};

    struct Pki {
        ca_pem: String,
        issuer: Issuer<'static, KeyPair>,
    }

    impl Pki {
        fn new(name: &str) -> Self {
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

        /// (cert, key) PEM for `san`.
        fn leaf(&self, san: &str) -> (String, String) {
            let key = KeyPair::generate().unwrap();
            let p = CertificateParams::new(vec![san.to_owned()]).unwrap();
            let c = p.signed_by(&key, &self.issuer).unwrap();
            (c.pem(), key.serialize_pem())
        }

        fn tls(&self, san: &str) -> Arc<InternalTls> {
            let (c, k) = self.leaf(san);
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

    async fn start(
        tls: Option<Arc<InternalTls>>,
    ) -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = axum::Router::new().route("/ping", axum::routing::get(|| async { "pong" }));
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(serve(listener, router, tls, async {
            let _ = rx.await;
        }));
        (addr, tx)
    }

    /// GET /ping over h2 (gRPC's transport) with tonic's TLS stack.
    async fn ping(addr: std::net::SocketAddr, tls: Option<&InternalTls>) -> Result<String, String> {
        let ch = endpoint(&addr.to_string(), tls)
            .map_err(|e| e.to_string())?
            .connect_timeout(Duration::from_secs(2))
            .connect()
            .await
            .map_err(|e| format!("connect: {e:?}"))?;
        let mut svc = ch;
        use tower::{Service, ServiceExt};
        let req = hyper::Request::builder()
            .uri(format!("{}/ping", url(&addr.to_string(), tls)))
            .body(tonic::body::Body::empty())
            .unwrap();
        let resp = svc
            .ready()
            .await
            .map_err(|e| e.to_string())?
            .call(req)
            .await
            .map_err(|e| format!("call: {e:?}"))?;
        let status = resp.status();
        let body = axum::body::to_bytes(axum::body::Body::new(resp.into_body()), 1024)
            .await
            .map_err(|e| e.to_string())?;
        if !status.is_success() {
            return Err(status.to_string());
        }
        Ok(String::from_utf8_lossy(&body).into_owned())
    }

    #[tokio::test]
    async fn mutual_tls_between_peers_of_one_ca() {
        let pki = Pki::new("ct internal CA");
        let (addr, stop) = start(Some(pki.tls(DEFAULT_SERVER_NAME))).await;
        let client = pki.tls(DEFAULT_SERVER_NAME);
        assert_eq!(ping(addr, Some(&client)).await.unwrap(), "pong");

        // Plain text, and a client of another CA, are refused.
        assert!(ping(addr, None).await.is_err());
        let other = Pki::new("someone else").tls(DEFAULT_SERVER_NAME);
        assert!(ping(addr, Some(&other)).await.is_err());
        let _ = stop.send(());
    }

    #[tokio::test]
    async fn a_server_certificate_must_carry_the_service_name() {
        let pki = Pki::new("ct internal CA");
        let (addr, stop) = start(Some(pki.tls("not-the-name.example"))).await;
        let client = pki.tls(DEFAULT_SERVER_NAME);
        assert!(ping(addr, Some(&client)).await.is_err());
        let _ = stop.send(());
    }

    #[tokio::test]
    async fn without_tls_it_is_plain_text() {
        let (addr, stop) = start(None).await;
        assert_eq!(ping(addr, None).await.unwrap(), "pong");
        let _ = stop.send(());
    }

    #[test]
    fn bad_pem_is_an_error() {
        let pki = Pki::new("ca");
        let (c, k) = pki.leaf(DEFAULT_SERVER_NAME);
        assert!(
            InternalTls::from_pem(b"", c.as_bytes(), k.as_bytes(), DEFAULT_SERVER_NAME).is_err()
        );
        assert!(
            InternalTls::from_pem(
                pki.ca_pem.as_bytes(),
                b"",
                k.as_bytes(),
                DEFAULT_SERVER_NAME
            )
            .is_err()
        );
        assert!(
            InternalTls::from_pem(
                pki.ca_pem.as_bytes(),
                c.as_bytes(),
                b"junk",
                DEFAULT_SERVER_NAME
            )
            .is_err()
        );
        assert_eq!(url("http://10.0.0.1:7400", None), "http://10.0.0.1:7400");
        assert_eq!(url("10.0.0.1:7400", None), "http://10.0.0.1:7400");
    }
}
