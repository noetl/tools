//! The HTTP clients of the tool, and the point from which a mutation may have
//! reached the server.
//!
//! Every mutation opens its own connection, and a connector layer marks the
//! moment that connection (TCP, proxy tunnel, TLS) is ready.  The connector
//! runs inside the request's own future, so when a deadline drops that future
//! before the mark, not one byte of the request can have been written.  With
//! pooled connections this could not be decided: `reqwest` does not say
//! whether a request was still waiting or already written to an idle one.
//!
//! The same layer makes the last check of an empty upload, just before the
//! request can be written.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use reqwest::{Client, ClientBuilder, Request, Response};
use tower_layer::Layer;
use tower_service::Service;

use super::config_error;
use super::payload::UploadFailure;
use crate::error::ToolError;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Shorter than common server idle limits, so a read rarely picks a
/// connection the server is closing.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(4);

tokio::task_local! {
    /// The mutation this task is sending.
    static MUTATION: Mutation;
}

#[derive(Clone)]
struct Mutation {
    unsettled: Arc<AtomicBool>,
    upload: Option<UploadFailure>,
}

/// The HTTP client of an [`ObjectStoreTool`](super::ObjectStoreTool).
///
/// It can be customized, for example with a DNS override, a proxy or a root
/// certificate, but these are always in force, whatever the customization
/// says:
///
/// * redirects are not followed, since they could carry credentials elsewhere;
/// * responses are not decompressed, so lengths and bytes are exact;
/// * requests are not retried inside the client;
/// * a create, put or delete uses a connection of its own, which is what lets
///   the tool tell "never sent" from "possibly applied".
///
/// Clones share their connections, which belong to one Tokio runtime.
#[derive(Clone)]
pub struct ObjectStoreClient {
    read: Client,
    write: Client,
}

impl ObjectStoreClient {
    /// Build the client.  `customize` starts from the default time limits and
    /// is called more than once, because reads and writes have separate
    /// connections.  Do not add default headers: they would be sent to every
    /// endpoint.
    pub fn new(customize: impl Fn(ClientBuilder) -> ClientBuilder) -> Result<Self, ToolError> {
        let builder = || {
            let defaults = Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .pool_idle_timeout(POOL_IDLE_TIMEOUT);
            // Mandatory settings come last, so they win.
            customize(defaults)
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .no_gzip()
                .no_brotli()
                .no_zstd()
                .no_deflate()
        };
        let build = |builder: ClientBuilder| {
            builder
                .build()
                .map_err(|_| config_error("the HTTP client could not be built"))
        };
        Ok(Self {
            read: build(builder())?,
            write: build(
                builder()
                    .pool_max_idle_per_host(0)
                    .connector_layer(MarkConnected),
            )?,
        })
    }

    pub(super) fn request(
        &self,
        method: reqwest::Method,
        url: reqwest::Url,
    ) -> reqwest::RequestBuilder {
        self.read.request(method, url)
    }

    pub(super) async fn read(&self, request: Request) -> reqwest::Result<Response> {
        self.read.execute(request).await
    }

    /// Send a mutation.  `unsettled` is false while its connection is being
    /// opened and true from the moment it could be written to.  If the last
    /// check of `upload` fails, nothing is sent.
    pub(super) async fn mutate(
        &self,
        request: Request,
        unsettled: &Arc<AtomicBool>,
        upload: Option<&UploadFailure>,
    ) -> reqwest::Result<Response> {
        // Until the connector is seen to run, assume the worse case.
        unsettled.store(true, Ordering::SeqCst);
        let mutation = Mutation {
            unsettled: unsettled.clone(),
            upload: upload.cloned(),
        };
        MUTATION.scope(mutation, self.write.execute(request)).await
    }
}

/// Connector layer that keeps [`MUTATION`] up to date.
#[derive(Clone)]
struct MarkConnected;

impl<S> Layer<S> for MarkConnected {
    type Service = Marked<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Marked(inner)
    }
}

#[derive(Clone)]
struct Marked<S>(S);

impl<S, T> Service<T> for Marked<S>
where
    S: Service<T>,
    S::Response: Send,
    S::Error: From<std::io::Error> + Send,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, target: T) -> Self::Future {
        let mutation = MUTATION.try_with(Clone::clone).ok();
        if let Some(mutation) = &mutation {
            mutation.unsettled.store(false, Ordering::SeqCst);
        }
        let connecting = self.0.call(target);
        Box::pin(async move {
            let connection = connecting.await?;
            if let Some(Mutation { unsettled, upload }) = &mutation {
                if let Some(upload) = upload {
                    upload.check_before_sending().await?;
                }
                unsettled.store(true, Ordering::SeqCst);
            }
            Ok(connection)
        })
    }
}
