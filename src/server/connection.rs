use crate::directory::AuthHandler;
use crate::ldap::operations::OperationLimits;
use crate::ldap::protocol::{BindAuthentication, LdapRequest, LdapResponse};
use crate::ldap::SimpleLdapCodec;
use crate::server::session::{ConnectionDisposition, LdapSession, SessionContext};
use crate::server::{DirectoryStore, ResourceLimits};
use futures::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::timeout;
use tokio_util::codec::Framed;
use tracing::{debug, info};

/// Everything a connection task needs besides its socket and shutdown signal.
pub(crate) struct ConnectionContext {
    pub directory: DirectoryStore,
    pub auth_handler: Arc<AuthHandler>,
    pub ad_compat: bool,
    pub limits: ResourceLimits,
    pub blocking_operations: Arc<Semaphore>,
    pub password_operations: Arc<Semaphore>,
}

pub(crate) async fn handle_connection(
    socket: TcpStream,
    context: ConnectionContext,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> crate::Result<()> {
    let ConnectionContext {
        directory,
        auth_handler,
        ad_compat,
        limits,
        blocking_operations,
        password_operations,
    } = context;
    let peer_addr = socket.peer_addr()?;
    info!(%peer_addr, "handling LDAP connection");

    let codec = SimpleLdapCodec::new(limits.max_message_bytes);
    let mut framed = Framed::new(socket, codec);
    let mut session = LdapSession::new();

    // Wait for the next request or a shutdown signal, whichever comes first.
    // The request branch is polled first so a query the client already sent is
    // still answered during a drain; only when no request is pending does the
    // shutdown signal close the connection. Idle connections therefore leave
    // immediately instead of waiting out `idle_timeout`.
    macro_rules! next_request {
        () => {
            tokio::select! {
                biased;
                next = timeout(limits.idle_timeout, framed.next()) => {
                    match next {
                        Err(_) => return Err(timed_out("LDAP connection idle timeout")),
                        Ok(None) => return Ok(()),
                        Ok(Some(Err(error))) => return Err(error.into()),
                        Ok(Some(Ok(message))) => message,
                    }
                }
                _ = shutdown.changed() => {
                    return Ok(());
                }
            }
        };
    }

    loop {
        let message = next_request!();

        let operation_name = request_name(&message.protocol_op);
        debug!(
            message_id = message.message_id,
            operation = operation_name,
            "received LDAP request"
        );

        let password_permit = if matches!(
            &message.protocol_op,
            LdapRequest::BindRequest {
                authentication: BindAuthentication::Simple(_),
                ..
            }
        ) {
            Some(
                Arc::clone(&password_operations)
                    .acquire_owned()
                    .await
                    .map_err(|_| unavailable("password-operation limiter closed"))?,
            )
        } else {
            None
        };
        let blocking_permit = Arc::clone(&blocking_operations)
            .acquire_owned()
            .await
            .map_err(|_| unavailable("blocking-operation limiter closed"))?;

        // Capture exactly one immutable snapshot for this operation. The bind
        // or search that follows therefore observes a single directory version,
        // never a mix of the old and new snapshot.
        let snapshot = directory.snapshot()?;
        let auth_handler = Arc::clone(&auth_handler);
        let operation_limits = OperationLimits {
            max_search_entries: limits.max_search_entries,
            max_search_duration: limits.search_timeout,
            max_search_response_bytes: limits.max_search_response_bytes,
        };

        let processed = tokio::task::spawn_blocking(move || {
            let _blocking_permit = blocking_permit;
            let _password_permit = password_permit;
            let mut session = session;
            let outcome = session.process(
                message,
                SessionContext {
                    directory: &snapshot,
                    auth_handler: &auth_handler,
                    ad_compat,
                    limits: operation_limits,
                },
            );
            (session, outcome)
        })
        .await
        .map_err(|error| {
            crate::YamlLdapError::Directory(format!("LDAP operation task failed: {error}"))
        })?;
        session = processed.0;
        let outcome = processed.1;

        for response in outcome.responses {
            debug!(
                message_id = response.message_id,
                operation = response_name(&response.protocol_op),
                "sending LDAP response"
            );
            timeout(limits.write_timeout, framed.send(response))
                .await
                .map_err(|_| timed_out("LDAP response write timeout"))??;
        }

        if outcome.disposition == ConnectionDisposition::Close {
            break;
        }
    }

    info!(%peer_addr, "LDAP connection closed");
    Ok(())
}

fn request_name(request: &LdapRequest) -> &'static str {
    match request {
        LdapRequest::BindRequest { .. } => "bind",
        LdapRequest::UnbindRequest => "unbind",
        LdapRequest::SearchRequest { .. } => "search",
        LdapRequest::CompareRequest { .. } => "compare",
        LdapRequest::AbandonRequest { .. } => "abandon",
        LdapRequest::ExtendedRequest { .. } => "extended",
    }
}

fn response_name(response: &LdapResponse) -> &'static str {
    match response {
        LdapResponse::BindResponse { .. } => "bind",
        LdapResponse::SearchResultEntry { .. } => "search-entry",
        LdapResponse::SearchResultDone { .. } => "search-done",
        LdapResponse::CompareResponse { .. } => "compare",
        LdapResponse::ExtendedResponse { .. } => "extended",
    }
}

fn timed_out(message: &'static str) -> crate::YamlLdapError {
    std::io::Error::new(std::io::ErrorKind::TimedOut, message).into()
}

fn unavailable(message: &'static str) -> crate::YamlLdapError {
    crate::YamlLdapError::Directory(message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::Directory;
    use crate::yaml::YamlSchema;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn unbind_closes_the_connection_without_a_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let directory = DirectoryStore::new(Directory::new(
            "dc=test,dc=com".to_string(),
            YamlSchema::default(),
        ));
        let limits = ResourceLimits::default();
        let blocking = Arc::new(Semaphore::new(limits.max_blocking_operations));
        let passwords = Arc::new(Semaphore::new(limits.max_password_operations));
        let (_close_tx, mut close_rx) = tokio::sync::watch::channel(false);
        let context = ConnectionContext {
            directory,
            auth_handler: Arc::new(AuthHandler::new(true)),
            ad_compat: false,
            limits,
            blocking_operations: blocking,
            password_operations: passwords,
        };

        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            handle_connection(socket, context, &mut close_rx)
                .await
                .unwrap();
        });

        let mut client = TcpStream::connect(address).await.unwrap();
        client
            .write_all(&[0x30, 0x05, 0x02, 0x01, 0x01, 0x42, 0x00])
            .await
            .unwrap();
        let mut byte = [0_u8; 1];
        let count = timeout(std::time::Duration::from_secs(1), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, 0);
        server.await.unwrap();
    }
}
