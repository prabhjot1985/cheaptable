//! A `valkv-apg` proxy process in etcd mode, for tests that go through the
//! proxy. Set `CT_TEST_APG_BIN` to the `valkv-apg` binary; without it such
//! tests print a notice and pass.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

/// The `valkv-apg` binary for tests, or `None` (with a notice) to skip.
pub fn apg_bin() -> Option<PathBuf> {
    match std::env::var("CT_TEST_APG_BIN") {
        Ok(v) if !v.is_empty() => Some(PathBuf::from(v)),
        _ => {
            eprintln!("CT_TEST_APG_BIN is not set: skipping (needs the valkv-apg binary)");
            None
        }
    }
}

/// A free local port (racy, as test ports are).
pub fn free_addr() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

pub struct Apg {
    pub node_id: String,
    pub http: SocketAddr,
    pub mgmt: SocketAddr,
    pub data_dir: PathBuf,
    bin: PathBuf,
    etcd: Vec<String>,
    prefix: String,
    env: Vec<(String, String)>,
    child: Option<Child>,
}

impl Apg {
    /// Starts a proxy node reading `prefix` from `etcd`, with its config
    /// cache in `data_dir`. Plain HTTP on [`Self::http`] proxies traffic.
    pub fn start(bin: &Path, etcd: &[String], prefix: &str, node_id: &str, data_dir: &Path) -> Apg {
        Self::start_with_env(bin, etcd, prefix, node_id, data_dir, &[])
    }

    /// [`Self::start`] with extra environment (e.g. `APG_SECRET_KEY`).
    pub fn start_with_env(
        bin: &Path,
        etcd: &[String],
        prefix: &str,
        node_id: &str,
        data_dir: &Path,
        env: &[(&str, &str)],
    ) -> Apg {
        let mut a = Apg {
            node_id: node_id.into(),
            http: free_addr(),
            mgmt: free_addr(),
            data_dir: data_dir.into(),
            bin: bin.into(),
            etcd: etcd.to_vec(),
            prefix: prefix.into(),
            env: env
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            child: None,
        };
        a.spawn();
        a
    }

    fn spawn(&mut self) {
        std::fs::create_dir_all(&self.data_dir).unwrap();
        // Access log and diagnostics, appended across restarts.
        let log_path = self.data_dir.with_extension("log");
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        eprintln!("valkv-apg {}: log in {}", self.node_id, log_path.display());
        let child = Command::new(&self.bin)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("APG_CONFIG_SOURCE", "etcd")
            .env("APG_ETCD_ENDPOINTS", self.etcd.join(","))
            .env("APG_ETCD_PREFIX", &self.prefix)
            .env("APG_NODE_ID", &self.node_id)
            .env("APG_DATA_DIR", &self.data_dir)
            .env("APG_LISTEN_HTTP", self.http.to_string())
            .env("APG_HTTP_MODE", "proxy")
            .env("APG_LISTEN_HTTPS", "")
            .env("APG_LISTEN_MGMT", self.mgmt.to_string())
            .env("APG_SHUTDOWN_GRACE_SECS", "1")
            .env(
                "APG_LOG_LEVEL",
                std::env::var("CT_TEST_APG_LOG").unwrap_or_else(|_| "warn".into()),
            )
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .expect("start valkv-apg");
        self.child = Some(child);
    }

    /// Stops the process (SIGKILL) and starts it again on the same ports and
    /// cache, with these etcd endpoints. Returns when it was spawned.
    pub fn restart_with(&mut self, etcd: &[String]) -> Instant {
        self.kill();
        self.etcd = etcd.to_vec();
        let t = Instant::now();
        self.spawn();
        t
    }

    pub fn kill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// `GET /status` of the management listener.
    pub async fn status(&self) -> Option<Value> {
        let r = reqwest::get(format!("http://{}/status", self.mgmt))
            .await
            .ok()?;
        r.json().await.ok()
    }

    /// `/readyz` answers 200: the node holds a configuration.
    pub async fn ready(&self) -> bool {
        reqwest::get(format!("http://{}/readyz", self.mgmt))
            .await
            .is_ok_and(|r| r.status().is_success())
    }

    pub async fn wait_ready(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        // Ready, and the traffic listener (opened a moment later) accepts.
        while !(self.ready().await && tokio::net::TcpStream::connect(self.http).await.is_ok()) {
            assert!(Instant::now() < deadline, "valkv-apg never became ready");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The etcd revision the node has applied.
    pub async fn applied(&self) -> i64 {
        self.status()
            .await
            .and_then(|s| s["applied_seq"].as_i64())
            .unwrap_or(0)
    }

    /// A client that sends `<tenant>.<base>` to this proxy.
    pub fn client(&self, hosts: &[String]) -> reqwest::Client {
        let mut b = reqwest::Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(64);
        for h in hosts {
            b = b.resolve(h, self.http);
        }
        b.build().unwrap()
    }

    /// `http://<host>:<port>` for a tenant host.
    pub fn base(&self, host: &str) -> String {
        format!("http://{host}:{}", self.http.port())
    }
}

impl Drop for Apg {
    fn drop(&mut self) {
        self.kill();
    }
}
