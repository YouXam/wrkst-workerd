// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! The `workerRouter` service: one socket in front of many Workers.
//!
//! It picks each request's Worker by a header the config names. The program that runs this one
//! sets the header to the target service's name, so that a Worker is published and withdrawn by
//! rewriting one header value.
//!
//! The router forwards `fetch` and `connect` and nothing else, as the old server did, and answers
//! a request it cannot place with 503. The header it dispatches on is removed before the request
//! reaches the Worker: the Worker cannot tell the router is there, and a subrequest cannot be
//! steered to another Worker by naming it in that header.

use std::cell::RefCell;
use std::pin::Pin;
use std::rc::Rc;
use std::rc::Weak;
use std::time::SystemTime;

use kj::http::ConnectResponse;
use kj::http::ConnectSettings;
use kj::http::Headers;
use kj::http::HeadersRef;
use kj::http::Method;
use kj::http::Service;
use kj::http::ServiceResponse;
use kj::http::ServiceResult;
use kj::io::AsyncInputStream;
use kj::io::AsyncIoStream;
use kj_rs::KjMaybe;
use kj_rs::KjOwn;
use worker::AlarmResult;
use worker::CxxWorkerInterface;
use worker::Interface;
use worker::ScheduledResult;
use workerd_capnp::worker_router;

use crate::Result;
use crate::bridge;
use crate::bridge::ffi;
use crate::channels::Channel;
use crate::channels::PendingToken;
use crate::channels::RequestMetadata;
use crate::channels::TokenUsage;
use crate::channels::WorkerInterface;
use crate::config::Factory;
use crate::config::Server;
use crate::config::optional_text;
use crate::config::text;
use crate::services::header_table;
use crate::services::not_transferable;
use crate::services::send_error;
use crate::services::unsupported;

/// A `workerRouter` service: the header to read, the prefix to prepend to its value, and the
/// server whose services the result names. Shared with each request it starts.
pub struct WorkerRouter(Rc<Inner>);

struct Inner {
    factory: Rc<Factory>,
    header: String,
    prefix: String,
    /// The server the header's value names, set once it exists: the services are built before it,
    /// and a Worker may be declared after the router.
    server: RefCell<Option<Weak<Server>>>,
}

impl WorkerRouter {
    pub fn new(factory: &Rc<Factory>, conf: worker_router::Reader<'_>) -> Result<Self> {
        Ok(Self(Rc::new(Inner {
            factory: Rc::clone(factory),
            // A router without one is refused before it is made (`make_service`).
            header: text(conf.get_header())?,
            prefix: optional_text(conf.has_service_prefix(), conf.get_service_prefix())?
                .unwrap_or_default(),
            server: RefCell::default(),
        })))
    }

    /// Points the router at the server whose services it picks among.
    pub fn link(&self, server: Weak<Server>) {
        *self.0.server.borrow_mut() = Some(server);
    }
}

impl Inner {
    /// The channel a request's headers name, if they name a service that is a Worker.
    fn target(&self, headers: HeadersRef<'_>) -> Option<Rc<dyn Channel>> {
        let suffix = headers.get_by_name(&self.header)?;
        if suffix.is_empty() {
            return None;
        }
        let suffix = std::str::from_utf8(suffix).ok()?;
        let name = format!("{}{suffix}", self.prefix);
        let server = self.server.borrow().as_ref()?.upgrade()?;
        server.worker_channel(&name)
    }

    fn table(&self) -> &kj::http::HeaderTable {
        header_table(&self.factory)
    }

    /// `headers` as the target sees them: without the dispatch header. The header is in the
    /// factory's table (the C++ factory's `buildHeaderTable` adds it), so kj can remove it.
    ///
    /// `self` is borrowed for `'a` too: the headers the edits produce are keyed by this service's
    /// factory table, so they must not outlive the borrow that reaches it.
    fn forwarded<'a>(&'a self, headers: HeadersRef<'a>) -> Result<bridge::EditedHeaders<'a>> {
        let edits = [ffi::HeaderEdit {
            name: self.header.clone(),
            value: KjMaybe::None,
        }];
        bridge::edit_headers(self.table(), headers.as_ffi(), &edits, &[])
    }
}

impl Channel for WorkerRouter {
    fn start_request(&self, metadata: KjOwn<RequestMetadata>) -> Result<KjOwn<WorkerInterface>> {
        Ok(RouterRequest {
            router: Rc::clone(&self.0),
            metadata: Some(metadata),
        }
        .into_kj())
    }

    fn token(&self, _usage: TokenUsage) -> Result<KjOwn<PendingToken>> {
        Err(not_transferable("WorkerRouterService"))
    }
}

/// One event on a [`WorkerRouter`], forwarded to the Worker the request names.
struct RouterRequest {
    router: Rc<Inner>,
    /// The event's metadata, which the target's request takes.
    metadata: Option<KjOwn<RequestMetadata>>,
}

impl RouterRequest {
    fn metadata(&mut self) -> Result<KjOwn<RequestMetadata>> {
        self.metadata
            .take()
            .ok_or_else(|| kj::failed!("a router request handles one event"))
    }

    /// The target the request names, or `None` when the router cannot place it.
    fn target(&self, headers: HeadersRef<'_>) -> Option<Rc<dyn Channel>> {
        self.router.target(headers)
    }
}

#[async_trait::async_trait(?Send)]
impl Service for RouterRequest {
    async fn request<'a>(
        &'a mut self,
        method: Method,
        url: &'a [u8],
        headers: HeadersRef<'a>,
        request_body: Pin<&'a mut AsyncInputStream>,
        response: ServiceResponse<'a>,
    ) -> ServiceResult {
        // The metadata is taken first: the headers below borrow the router for the event.
        let metadata = self.metadata()?;
        let table = self.router.table();
        let Some(target) = self.target(headers) else {
            send_error(response, 503, "Service Unavailable", &Headers::new(table)).await?;
            return Ok(());
        };
        let forwarded = self.router.forwarded(headers)?;
        let headers = HeadersRef::from(&*forwarded);
        let mut worker = CxxWorkerInterface::new(target.start_request(metadata)?);
        worker
            .request(method, url, headers, request_body, response)
            .await
    }

    async fn connect<'a>(
        &'a mut self,
        host: &'a [u8],
        headers: HeadersRef<'a>,
        connection: Pin<&'a mut AsyncIoStream>,
        response: ConnectResponse<'a>,
        settings: ConnectSettings<'a>,
    ) -> ServiceResult {
        // The metadata is taken first: the headers below borrow the router for the event.
        let metadata = self.metadata()?;
        let table = self.router.table();
        let Some(target) = self.target(headers) else {
            response.reject(503, "Service Unavailable", &Headers::new(table), None)?;
            return Ok(());
        };
        let forwarded = self.router.forwarded(headers)?;
        let headers = HeadersRef::from(&*forwarded);
        // Reborrowed for this call, so the settings and the edited headers share one lifetime.
        let mut tls_starter = settings.tls_starter.into();
        let settings = super::reborrow_settings(settings.use_tls, &mut tls_starter);
        let mut worker = CxxWorkerInterface::new(target.start_request(metadata)?);
        worker
            .connect(host, headers, connection, response, settings)
            .await
    }
}

#[async_trait::async_trait(?Send)]
impl worker::Interface for RouterRequest {
    async fn run_scheduled(
        &mut self,
        _time: &SystemTime,
        _cron: &str,
    ) -> worker::Result<ScheduledResult> {
        Err(unsupported("Worker routers").into())
    }

    async fn run_alarm(
        &mut self,
        _time: &SystemTime,
        _retry_count: u32,
    ) -> worker::Result<AlarmResult> {
        Err(unsupported("Worker routers").into())
    }
}
