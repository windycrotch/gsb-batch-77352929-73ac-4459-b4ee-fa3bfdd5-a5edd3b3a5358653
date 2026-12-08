pub mod connection;
pub mod session;

use crate::config::Config;
use crate::directory::{AuthHandler, Directory};
use crate::yaml::{self, YamlWatcher};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, error, info, warn};

/// Runtime limits applied to each server instance.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ResourceLimits {
    pub max_connections: usize,
    pub max_blocking_operations: usize,
    pub max_password_operations: usize,
    pub max_message_bytes: usize,
    pub max_search_entries: usize,
    pub max_search_response_bytes: usize,
    pub idle_timeout: Duration,
    pub write_timeout: Duration,
    pub search_timeout: Duration,
    pub shutdown_grace: Duration,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_connections: 128,
            max_blocking_operations: 8,
            max_password_operations: 4,
            max_message_bytes: 1024 * 1024,
            max_search_entries: 1_000,
            max_search_response_bytes: 16 * 1024 * 1024,
            idle_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(10),
            search_timeout: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(5),
        }
    }
}

/// A running server that can be shut down without aborting its task.
pub struct ServerHandle {
    local_addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<crate::Result<()>>>,
}

impl ServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn shutdown(mut self) -> crate::Result<()> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        let task = self.task.take().ok_or_else(|| {
            crate::YamlLdapError::Directory("server task was already consumed".to_string())
        })?;
        task.await.map_err(|error| {
            crate::YamlLdapError::Directory(format!("server task failed: {error}"))
        })?
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct DirectoryStore(Arc<RwLock<Arc<Directory>>>);

impl DirectoryStore {
    fn new(directory: Directory) -> Self {
        Self(Arc::new(RwLock::new(Arc::new(directory))))
    }

    pub(crate) fn snapshot(&self) -> crate::Result<Arc<Directory>> {
        self.0
            .read()
            .map(|snapshot| Arc::clone(&snapshot))
            .map_err(|error| {
                crate::YamlLdapError::Directory(format!(
                    "failed to read directory snapshot: {error}"
                ))
            })
    }

    /// Install a fully compiled snapshot. The swap is a single pointer write
    /// under the write lock, so no reader can ever observe a partially built
    /// directory: a connection either keeps its previously captured snapshot
    /// or sees the complete new one.
    fn replace(&self, directory: Directory) -> crate::Result<()> {
        let mut snapshot = self.0.write().map_err(|error| {
            crate::YamlLdapError::Directory(format!(
                "failed to replace directory snapshot: {error}"
            ))
        })?;
        *snapshot = Arc::new(directory);
        Ok(())
    }
}

pub struct Server {
    config: Config,
    directory: DirectoryStore,
    auth_handler: Arc<AuthHandler>,
    limits: ResourceLimits,
}

impl Server {
    pub async fn new(config: Config) -> crate::Result<Self> {
        let directory = load_directory(config.yaml_file(), config.base_dn()).await?;

        info!("Loaded directory with base DN: {}", directory.base_dn);

        let auth_handler = AuthHandler::new(config.allows_anonymous_access());

        Ok(Self {
            config,
            directory: DirectoryStore::new(directory),
            auth_handler: Arc::new(auth_handler),
            limits: ResourceLimits::default(),
        })
    }

    pub fn with_resource_limits(mut self, limits: ResourceLimits) -> crate::Result<Self> {
        if limits.max_connections == 0
            || limits.max_blocking_operations == 0
            || limits.max_password_operations == 0
            || limits.max_message_bytes == 0
            || limits.max_search_entries == 0
            || limits.max_search_response_bytes == 0
        {
            return Err(crate::YamlLdapError::Config(
                "server resource limits must be greater than zero".to_string(),
            ));
        }
        self.limits = limits;
        Ok(self)
    }

    pub async fn start(self) -> crate::Result<ServerHandle> {
        let listener = TcpListener::bind(self.config.bind_address()).await?;
        let local_addr = listener.local_addr()?;
        let (shutdown, receiver) = oneshot::channel();
        let task = tokio::spawn(async move {
            self.run_with_listener_until(listener, async move {
                let _ = receiver.await;
            })
            .await
        });
        Ok(ServerHandle {
            local_addr,
            shutdown: Some(shutdown),
            task: Some(task),
        })
    }

    pub async fn run(self) -> crate::Result<()> {
        let listener = TcpListener::bind(self.config.bind_address()).await?;
        self.run_with_listener_until(listener, shutdown_signal())
            .await
    }

    /// Run the server using an already-bound listener.
    ///
    /// This is useful for embedding and allows tests to bind port zero without a race.
    pub async fn run_with_listener(self, listener: TcpListener) -> crate::Result<()> {
        self.run_with_listener_until(listener, std::future::pending())
            .await
    }

    /// Run using an already-bound listener until the shutdown signal resolves.
    pub async fn run_with_listener_until<S>(
        self,
        listener: TcpListener,
        shutdown: S,
    ) -> crate::Result<()>
    where
        S: Future<Output = ()>,
    {
        tokio::pin!(shutdown);

        // Set up hot-reload if enabled
        let (_watcher_guard, mut reload_rx) = if self.config.hot_reload() {
            info!("Hot-reload enabled, watching YAML file for changes");
            let (watcher, rx) = YamlWatcher::new(self.config.yaml_file())?;
            (Some(watcher), Some(rx))
        } else {
            (None, None)
        };

        info!("LDAP server listening on {}", listener.local_addr()?);

        // Connections get this receiver so a shutdown can drain them promptly
        // instead of waiting out an idle timeout.
        let (close_tx, close_rx) = tokio::sync::watch::channel(false);

        let connections = Arc::new(Semaphore::new(self.limits.max_connections));
        let blocking_operations = Arc::new(Semaphore::new(self.limits.max_blocking_operations));
        let password_operations = Arc::new(Semaphore::new(self.limits.max_password_operations));
        let mut tasks = JoinSet::new();

        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => {
                    info!("Shutdown requested; no longer accepting LDAP connections");
                    break;
                }
                reload = async {
                    match reload_rx.as_mut() {
                        Some(receiver) => receiver.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if reload.is_err() {
                        reload_rx = None;
                        continue;
                    }
                    info!("Reloading YAML directory file");
                    // Compile the candidate off the runtime so the accept loop
                    // stays responsive; the new snapshot becomes visible only
                    // after it is fully parsed, validated, and built.
                    match compile_reload(
                        self.config.yaml_file(),
                        self.config.base_dn(),
                        self.directory.snapshot().ok(),
                    )
                    .await
                    {
                        Ok(directory) => {
                            if let Err(error) = self.directory.replace(directory) {
                                error!("Failed to install reloaded directory: {error}");
                            } else {
                                info!("Successfully reloaded directory snapshot");
                            }
                        }
                        Err(error) => {
                            error!("Keeping previous directory after reload failure: {error}")
                        }
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((socket, addr)) => {
                            let permit = match Arc::clone(&connections).try_acquire_owned() {
                                Ok(permit) => permit,
                                Err(_) => {
                                    warn!("Connection limit reached; rejecting {addr}");
                                    continue;
                                }
                            };
                            info!("New connection from {addr}");
                            let context = connection::ConnectionContext {
                                directory: self.directory.clone(),
                                auth_handler: Arc::clone(&self.auth_handler),
                                ad_compat: self.config.ad_compat(),
                                limits: self.limits.clone(),
                                blocking_operations: Arc::clone(&blocking_operations),
                                password_operations: Arc::clone(&password_operations),
                            };
                            let mut close_rx = close_rx.clone();
                            tasks.spawn(async move {
                                let _permit = permit;
                                if let Err(error) = connection::handle_connection(
                                    socket,
                                    context,
                                    &mut close_rx,
                                ).await {
                                    error!("Connection error from {addr}: {error}");
                                }
                            });
                        }
                        Err(error) => {
                            error!("Failed to accept connection: {error}");
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
                result = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Err(error)) = result {
                        error!("Connection task failed: {error}");
                    }
                }
            }
        }

        // Stop accepting new connections immediately: dropping the listener
        // makes further connection attempts fail instead of queueing in the
        // kernel backlog for a process that is about to exit.
        drop(listener);
        // Then let established connections finish naturally. Idle connections
        // observe the close signal immediately; a connection in the middle of
        // an operation finishes it before closing.
        let _ = close_tx.send(true);
        let deadline = Instant::now() + self.limits.shutdown_grace;
        let mut aborted = false;
        while !tasks.is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                warn!("Shutdown grace elapsed; aborting remaining connections");
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                aborted = true;
                break;
            }
            match tokio::time::timeout(remaining, tasks.join_next()).await {
                Ok(Some(Err(error))) => error!("Connection task failed during shutdown: {error}"),
                Ok(Some(Ok(()))) | Ok(None) => {}
                Err(_) => {
                    warn!("Shutdown grace elapsed; aborting remaining connections");
                    tasks.abort_all();
                    while tasks.join_next().await.is_some() {}
                    aborted = true;
                    break;
                }
            }
        }
        debug!(aborted, "LDAP server drained connections");

        info!("LDAP server stopped");
        Ok(())
    }
}

/// Resolve when the process receives a shutdown request.
///
/// `Ctrl+C` (SIGINT) always works. On Unix, SIGTERM is also honoured so
/// process managers can request a graceful drain while the listeners stop
/// accepting new connections. On Windows, `Ctrl+Break` is honoured too, which
/// lets a console-attached parent request the same graceful path.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(stream) => stream,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(windows)]
    {
        let mut ctrl_break = match tokio::signal::windows::ctrl_break() {
            Ok(stream) => stream,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = ctrl_break.recv() => {}
        }
    }
    #[cfg(all(not(unix), not(windows)))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Compile a hot-reload candidate outside the async runtime.
///
/// Reuse is keyed off the previously published snapshot so unchanged entries
/// are shared rather than cloned, keeping the peak of two live snapshots close
/// to a single snapshot's footprint.
async fn compile_reload(
    yaml_path: &std::path::Path,
    base_dn_override: Option<&str>,
    previous: Option<Arc<Directory>>,
) -> crate::Result<Directory> {
    let content = tokio::fs::read_to_string(yaml_path).await?;
    let base_dn = base_dn_override.map(str::to_owned);
    tokio::task::spawn_blocking(move || {
        let (yaml_directory, schema) = yaml::parser::parse_directory_content(&content)?;
        yaml::compiler::compile_directory_reusing(
            yaml_directory,
            schema,
            base_dn.as_deref(),
            previous.as_deref(),
        )
    })
    .await
    .map_err(|error| {
        crate::YamlLdapError::Directory(format!("directory reload task failed: {error}"))
    })?
}

async fn load_directory(
    yaml_path: &std::path::Path,
    base_dn_override: Option<&str>,
) -> crate::Result<Directory> {
    yaml::compile_directory_file(yaml_path, base_dn_override).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::path::PathBuf;
    use tempfile::NamedTempFile;

    fn create_test_yaml_file() -> NamedTempFile {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "directory:").unwrap();
        writeln!(file, "  base_dn: dc=test,dc=com").unwrap();
        writeln!(file, "entries:").unwrap();
        writeln!(file, "  - dn: cn=test,dc=test,dc=com").unwrap();
        writeln!(file, "    objectClass: [top, person]").unwrap();
        writeln!(file, "    cn: test").unwrap();
        writeln!(file, "    sn: Test").unwrap();
        file.flush().unwrap();
        file
    }

    #[tokio::test]
    async fn test_server_new() {
        let yaml_file = create_test_yaml_file();
        let config = Config::new(yaml_file.path());

        let server = Server::new(config).await.unwrap();
        assert_eq!(
            server.directory.snapshot().unwrap().base_dn,
            "dc=test,dc=com"
        );
        assert!(!server.auth_handler.is_anonymous_allowed());
    }

    #[tokio::test]
    async fn test_server_new_with_anonymous() {
        let yaml_file = create_test_yaml_file();
        let config = Config::new(yaml_file.path()).with_anonymous_access(true);

        let server = Server::new(config).await.unwrap();
        assert!(server.auth_handler.is_anonymous_allowed());
    }

    #[tokio::test]
    async fn test_server_applies_base_dn_override() {
        let yaml_file = create_test_yaml_file();
        let config = Config::new(yaml_file.path()).with_base_dn("dc=override,dc=example");

        let server = Server::new(config).await.unwrap();

        assert_eq!(
            server.directory.snapshot().unwrap().base_dn,
            "dc=override,dc=example"
        );
        assert!(server
            .directory
            .snapshot()
            .unwrap()
            .entry_exists("cn=test,dc=override,dc=example"));
    }

    #[tokio::test]
    async fn test_server_new_invalid_yaml() {
        let config = Config::new(PathBuf::from("/nonexistent/file.yaml"));

        let result = Server::new(config).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_server_run_with_hot_reload() {
        let yaml_file = create_test_yaml_file();
        let config = Config::new(yaml_file.path())
            .with_bind_address("127.0.0.1:0".parse().unwrap())
            .with_hot_reload(true);

        let server = Server::new(config).await.unwrap();
        let handle = server.start().await.unwrap();
        tokio::net::TcpStream::connect(handle.local_addr())
            .await
            .unwrap();
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_server_run_without_hot_reload() {
        let yaml_file = create_test_yaml_file();
        let config = Config::new(yaml_file.path())
            .with_bind_address("127.0.0.1:0".parse().unwrap())
            .with_anonymous_access(true);

        let server = Server::new(config).await.unwrap();
        let handle = server.start().await.unwrap();
        tokio::net::TcpStream::connect(handle.local_addr())
            .await
            .unwrap();
        handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reload_reuses_unchanged_entries_between_snapshots() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "directory:\n  base_dn: dc=test,dc=com\nentries:").unwrap();
        writeln!(file, "  - dn: cn=a,dc=test,dc=com").unwrap();
        writeln!(file, "    objectClass: [top, person]").unwrap();
        writeln!(file, "    cn: a").unwrap();
        writeln!(file, "    sn: A").unwrap();
        writeln!(file, "  - dn: cn=b,dc=test,dc=com").unwrap();
        writeln!(file, "    objectClass: [top, person]").unwrap();
        writeln!(file, "    cn: b").unwrap();
        writeln!(file, "    sn: B").unwrap();
        file.flush().unwrap();

        let first_snapshot = crate::yaml::compile_directory_file(file.path(), None)
            .await
            .unwrap();

        // Change only entry `b`; entry `a` must be shared, not reallocated.
        use std::io::Seek;
        file.as_file_mut().set_len(0).unwrap();
        file.rewind().unwrap();
        writeln!(file, "directory:\n  base_dn: dc=test,dc=com\nentries:").unwrap();
        writeln!(file, "  - dn: cn=a,dc=test,dc=com").unwrap();
        writeln!(file, "    objectClass: [top, person]").unwrap();
        writeln!(file, "    cn: a").unwrap();
        writeln!(file, "    sn: A").unwrap();
        writeln!(file, "  - dn: cn=b,dc=test,dc=com").unwrap();
        writeln!(file, "    objectClass: [top, person]").unwrap();
        writeln!(file, "    cn: b").unwrap();
        writeln!(file, "    sn: B-changed").unwrap();
        file.flush().unwrap();

        let second_snapshot = crate::yaml::compiler::compile_directory_file_reusing(
            file.path(),
            None,
            Some(&first_snapshot),
        )
        .await
        .unwrap();

        let first_a = first_snapshot.get_entry("cn=a,dc=test,dc=com").unwrap();
        let second_a = second_snapshot.get_entry("cn=a,dc=test,dc=com").unwrap();
        assert!(
            Arc::ptr_eq(&first_a, &second_a),
            "unchanged entry must be shared between snapshots"
        );

        let second_b = second_snapshot.get_entry("cn=b,dc=test,dc=com").unwrap();
        assert_eq!(
            second_b.get_attribute("sn").unwrap().values[0].as_string(),
            "B-changed"
        );
    }

    #[tokio::test]
    async fn failed_reload_leaves_the_previous_snapshot_available() {
        let yaml_file = create_test_yaml_file();
        let config = Config::new(yaml_file.path())
            .with_bind_address("127.0.0.1:0".parse().unwrap())
            .with_anonymous_access(true)
            .with_hot_reload(true);
        let server = Server::new(config).await.unwrap();
        let store = server.directory.clone();
        let previous = store.snapshot().unwrap();
        let handle = server.start().await.unwrap();

        // Repeatedly publish invalid files; the running server must keep
        // serving the last complete snapshot.
        let path = yaml_file.path().to_path_buf();
        for broken in [
            "directory:\n  base_dn: dc=test,dc=com\nentries:\n  - dn: cn=x,dc=test,dc=com\n    objectClass: [top, person]\n    cn: [unclosed\n",
            "directory:\n  base_dn: dc=test,dc=com\nentries:\n  - dn: cn=out,dc=other,dc=org\n    objectClass: [top]\n",
            "not: a directory\n",
        ] {
            std::fs::write(&path, broken).unwrap();
            tokio::time::sleep(Duration::from_millis(1200)).await;
        }

        // The live snapshot is still the complete original directory.
        let current = store.snapshot().unwrap();
        assert_eq!(current.base_dn, "dc=test,dc=com");
        assert!(current.entry_exists("cn=test,dc=test,dc=com"));

        handle.shutdown().await.unwrap();
        assert!(previous.entry_exists("cn=test,dc=test,dc=com"));
    }

    #[tokio::test]
    async fn a_captured_snapshot_survives_a_concurrent_replace() {
        // A connection captures one Arc<Directory> per operation. Even if the
        // store installs a different snapshot while that operation is running,
        // the captured one stays complete and unchanged.
        let yaml_file = create_test_yaml_file();
        let original = crate::yaml::compile_directory_file(yaml_file.path(), None)
            .await
            .unwrap();

        let replacement_text = "directory:\n  base_dn: dc=test,dc=com\nentries:\n  - dn: cn=new,dc=test,dc=com\n    objectClass: [top, person]\n    cn: new\n    sn: New\n";
        let (yaml_dir, schema) =
            crate::yaml::parser::parse_directory_content(replacement_text).unwrap();
        let replacement =
            crate::yaml::compiler::compile_directory_reusing(yaml_dir, schema, None, None).unwrap();

        let store = DirectoryStore::new(original);
        let captured = store.snapshot().unwrap();
        store.replace(replacement).unwrap();

        // The captured snapshot is unaffected by the swap and remains whole.
        assert!(captured.entry_exists("cn=test,dc=test,dc=com"));
        assert!(!captured.entry_exists("cn=new,dc=test,dc=com"));

        // The live snapshot reflects the replacement.
        let live = store.snapshot().unwrap();
        assert!(!live.entry_exists("cn=test,dc=test,dc=com"));
        assert!(live.entry_exists("cn=new,dc=test,dc=com"));
    }
}
