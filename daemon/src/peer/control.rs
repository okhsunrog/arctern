//! Control-channel client: the tarpc `ArcternControlClient` over the
//! remote `arctern stdinserver-dispatch ... control` child's stdio.
//! tarpc owns the request-id demux; this module keeps only the error
//! mapping and the per-request deadline policy.

use arctern_transport::{ArcternControlClient, WireError};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};

#[derive(Debug, Error)]
pub enum RpcError {
    #[error("control channel closed")]
    ChannelClosed,
    #[error("control request timed out")]
    Timeout,
    #[error("server returned error: {0}")]
    Server(WireError),
    #[error("transport: {0}")]
    Transport(String),
}

impl From<tarpc::client::RpcError> for RpcError {
    fn from(e: tarpc::client::RpcError) -> Self {
        match e {
            tarpc::client::RpcError::Shutdown => RpcError::ChannelClosed,
            tarpc::client::RpcError::DeadlineExceeded => RpcError::Timeout,
            other => RpcError::Transport(other.to_string()),
        }
    }
}

impl From<WireError> for RpcError {
    fn from(e: WireError) -> Self {
        RpcError::Server(e)
    }
}

/// Per-request ceiling. The control channel carries only small RPC
/// frames (bulk transfer goes over recv channels), so any request that
/// outlives this has hit a dead or half-open session — surface it as an
/// error rather than letting the caller (or the reconnect probe) hang
/// forever on a connection the kernel hasn't yet torn down.
pub const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// A fresh tarpc context with the control-channel deadline (tarpc's
/// default is 10s — too tight for a snapshot listing on a dataset with
/// tens of thousands of snapshots).
pub fn ctx() -> tarpc::context::Context {
    let mut c = tarpc::context::current();
    c.deadline = std::time::Instant::now() + REQUEST_TIMEOUT;
    c
}

/// Shorter than the reconnect probe's 20s: a receiver that has just
/// started has nothing queued ahead of this request, and a refusal
/// should reach the console promptly.
pub const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Build the client over a pair of byte streams (the channel's
/// stdout/stdin in production; duplex pipes in tests) and spawn its
/// dispatch task.
pub fn spawn<R, W>(reader: R, writer: W) -> ArcternControlClient
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let transport = arctern_transport::transport(tokio::io::join(reader, writer));
    ArcternControlClient::new(tarpc::client::Config::default(), transport).spawn()
}

/// One `log_cursor` round trip. Spawning the remote control process
/// succeeds even when the receiver refuses it at once (ACL, key pin,
/// bad config, missing binary), so a link only counts as connected
/// after the channel has answered.
pub async fn handshake(client: &ArcternControlClient) -> Result<(), RpcError> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, client.log_cursor(ctx()))
        .await
        .map_err(|_| RpcError::Timeout)??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use arctern_transport::{ArcternControl, GuidsReply, ProxyReply, WireError};
    use tarpc::server::{BaseChannel, Channel};
    use tokio::time::Instant;

    use super::*;

    #[derive(Clone)]
    struct CursorOnly;

    impl ArcternControl for CursorOnly {
        async fn list_receiver_guids(
            self,
            _: tarpc::context::Context,
            _: String,
            _: Option<String>,
        ) -> Result<GuidsReply, WireError> {
            unimplemented!()
        }
        async fn discard_partial_recv(
            self,
            _: tarpc::context::Context,
            _: String,
        ) -> Result<(), WireError> {
            unimplemented!()
        }
        async fn log_cursor(self, _: tarpc::context::Context) -> u64 {
            7
        }
        async fn proxy(
            self,
            _: tarpc::context::Context,
            _: String,
            _: String,
            _: Option<String>,
        ) -> Result<ProxyReply, WireError> {
            unimplemented!()
        }
    }

    // A receiver that refused the channel used to read as connected
    // until the 15s probe noticed, and the loop reconnected with no
    // backoff.
    #[tokio::test(start_paused = true)]
    async fn channel_closed_before_answering_fails() {
        let (local, remote) = tokio::io::duplex(1024);
        drop(remote);
        let (r, w) = tokio::io::split(local);
        let started = Instant::now();
        let err = handshake(&spawn(r, w)).await.unwrap_err();
        assert!(!matches!(err, RpcError::Timeout), "got {err:?}");
        assert!(started.elapsed() < HANDSHAKE_TIMEOUT);
    }

    // A remote that accepted the channel but never answered used to be
    // reported connected as well.
    #[tokio::test(start_paused = true)]
    async fn channel_that_never_answers_times_out() {
        let (local, _remote) = tokio::io::duplex(1024);
        let (r, w) = tokio::io::split(local);
        let started = Instant::now();
        let err = handshake(&spawn(r, w)).await.unwrap_err();
        assert!(matches!(err, RpcError::Timeout), "got {err:?}");
        assert!(started.elapsed() >= HANDSHAKE_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn channel_that_answers_succeeds() {
        let (local, remote) = tokio::io::duplex(1024);
        tokio::spawn(async move {
            use futures_util::StreamExt;
            BaseChannel::with_defaults(arctern_transport::transport(remote))
                .execute(CursorOnly.serve())
                .for_each(|handler| handler)
                .await;
        });
        let (r, w) = tokio::io::split(local);
        handshake(&spawn(r, w)).await.unwrap();
    }
}
