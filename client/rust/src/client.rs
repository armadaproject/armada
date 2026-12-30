use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use tonic::transport::{Channel, ClientTlsConfig};
use tracing::instrument;

use crate::api::{
    CancellationResult, EventStreamMessage, GetJobRequest, GetJobResponse, JobCancelRequest,
    JobSetCancelRequest, JobSetRequest, JobSubmitRequest, JobSubmitResponse, ListJobsRequest,
    ListJobsResponse, event_client::EventClient, jobs_client::JobsClient,
    submit_client::SubmitClient,
};
use crate::auth::TokenProvider;
use crate::error::Error;

/// Armada gRPC client providing job submission and event-stream watching.
///
/// # Construction
///
/// Use [`ArmadaClient::connect`] for plaintext (dev / in-cluster) connections,
/// [`ArmadaClient::connect_tls`] for production clusters using system root certificates,
/// or [`ArmadaClient::connect_tls_with_config`] when you need a custom CA, domain
/// override, or mutual TLS. All constructors accept any [`TokenProvider`] — pass
/// [`crate::StaticTokenProvider`] for a static bearer token or supply your own
/// implementation for dynamic auth.
///
/// ```no_run
/// # use armada_client::{ArmadaClient, StaticTokenProvider};
/// # use armada_client::tonic::transport::{Certificate, ClientTlsConfig};
/// # async fn example() -> Result<(), armada_client::Error> {
/// // Plaintext
/// let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("tok"))
///     .await?;
///
/// // TLS (uses system root certificates)
/// let client = ArmadaClient::connect_tls("https://armada.example.com:443", StaticTokenProvider::new("tok"))
///     .await?;
///
/// // TLS with a custom CA
/// let pem = std::fs::read("ca.pem")?;
/// let client = ArmadaClient::connect_tls_with_config(
///     "https://armada.example.com:443",
///     ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem)),
///     StaticTokenProvider::new("tok"),
/// ).await?;
/// # Ok(())
/// # }
/// ```
///
/// # Cloning
///
/// `ArmadaClient` is `Clone`. All clones share the same underlying channel and
/// connection pool — cloning is `O(1)` and is the correct way to distribute the
/// client across tasks:
///
/// ```no_run
/// # use armada_client::{ArmadaClient, StaticTokenProvider};
/// # async fn example() -> Result<(), armada_client::Error> {
/// let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("tok"))
///     .await?;
///
/// let c1 = client.clone();
/// let c2 = client.clone();
/// tokio::spawn(async move { /* use c1 */ });
/// tokio::spawn(async move { /* use c2 */ });
/// # Ok(())
/// # }
/// ```
///
/// # Timeouts
///
/// Apply a per-call deadline with [`ArmadaClient::with_timeout`]. When set,
/// every RPC is governed by the deadline for its **entire duration**. For
/// unary calls (`submit`) the deadline covers the round-trip. For streaming
/// calls (`watch`) it covers the full lifetime of the stream — if the timeout
/// elapses while events are still being received the stream is cancelled with
/// a `DEADLINE_EXCEEDED` status.
#[derive(Clone)]
pub struct ArmadaClient {
    submit_client: SubmitClient<Channel>,
    event_client: EventClient<Channel>,
    jobs_client: JobsClient<Channel>,
    token_provider: Arc<dyn TokenProvider + Send + Sync>,
    timeout: Option<Duration>,
}

impl ArmadaClient {
    /// Connect to an Armada server at `endpoint` using plaintext (no TLS).
    ///
    /// `endpoint` must be a valid URI, e.g. `"http://localhost:50051"`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidUri`] if the URI is malformed, or
    /// [`Error::Transport`] if the connection cannot be established.
    pub async fn connect(
        endpoint: impl Into<String>,
        token_provider: impl TokenProvider + 'static,
    ) -> Result<Self, Error> {
        let channel = Channel::from_shared(endpoint.into())
            .map_err(|e| Error::InvalidUri(e.to_string()))?
            .connect()
            .await?;
        Ok(Self::from_parts(channel, token_provider))
    }

    /// Connect to an Armada server at `endpoint` using TLS.
    ///
    /// Uses the system's native root certificates to verify the server
    /// certificate. `endpoint` should use the `https://` scheme,
    /// e.g. `"https://armada.example.com:443"`.
    ///
    /// For clusters with a private or self-signed CA, use
    /// [`ArmadaClient::connect_tls_with_config`] instead.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidUri`] if the URI is malformed, or
    /// [`Error::Transport`] if TLS configuration or the connection fails.
    pub async fn connect_tls(
        endpoint: impl Into<String>,
        token_provider: impl TokenProvider + 'static,
    ) -> Result<Self, Error> {
        let channel = Channel::from_shared(endpoint.into())
            .map_err(|e| Error::InvalidUri(e.to_string()))?
            .tls_config(ClientTlsConfig::new())?
            .connect()
            .await?;
        Ok(Self::from_parts(channel, token_provider))
    }

    /// Connect to an Armada server at `endpoint` using a caller-supplied TLS config.
    ///
    /// Use this when you need to supply a custom CA certificate (e.g. a private or
    /// self-signed CA), override the server domain name, or configure mutual TLS.
    /// Build the config with [`tonic::transport::ClientTlsConfig`], accessible via
    /// `armada_client::tonic::transport::ClientTlsConfig` — no direct tonic dependency needed.
    ///
    /// # Example — custom CA
    ///
    /// ```no_run
    /// use armada_client::{ArmadaClient, StaticTokenProvider};
    /// use armada_client::tonic::transport::{Certificate, ClientTlsConfig};
    ///
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// let pem = std::fs::read("ca.pem")?;
    /// let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem));
    /// let client = ArmadaClient::connect_tls_with_config(
    ///     "https://armada.example.com:443",
    ///     tls,
    ///     StaticTokenProvider::new("tok"),
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidUri`] if the URI is malformed, or
    /// [`Error::Transport`] if TLS configuration or the connection fails.
    pub async fn connect_tls_with_config(
        endpoint: impl Into<String>,
        tls_config: ClientTlsConfig,
        token_provider: impl TokenProvider + 'static,
    ) -> Result<Self, Error> {
        let channel = Channel::from_shared(endpoint.into())
            .map_err(|e| Error::InvalidUri(e.to_string()))?
            .tls_config(tls_config)?
            .connect()
            .await?;
        Ok(Self::from_parts(channel, token_provider))
    }

    fn from_parts(channel: Channel, token_provider: impl TokenProvider + 'static) -> Self {
        Self {
            submit_client: SubmitClient::new(channel.clone()),
            event_client: EventClient::new(channel.clone()),
            jobs_client: JobsClient::new(channel),
            token_provider: Arc::new(token_provider),
            timeout: None,
        }
    }

    /// Set a default timeout applied to every RPC call.
    ///
    /// When the timeout elapses the call fails with [`Error::Grpc`] wrapping a
    /// `DEADLINE_EXCEEDED` status. For streaming calls like
    /// [`ArmadaClient::watch`], the deadline covers the **entire stream
    /// duration** — if it elapses while events are still arriving the stream
    /// is cancelled immediately.
    ///
    /// Returns `self` so the call can be chained directly after construction:
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use armada_client::{ArmadaClient, StaticTokenProvider};
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("tok"))
    ///     .await?
    ///     .with_timeout(Duration::from_secs(30));
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    fn apply_timeout<T>(&self, req: &mut tonic::Request<T>) {
        if let Some(t) = self.timeout {
            req.set_timeout(t);
        }
    }

    /// Submit a batch of jobs to Armada.
    ///
    /// Attaches an `authorization` header on every call using the configured
    /// [`TokenProvider`] (e.g. `Bearer <token>` or `Basic <credentials>`). Multiple job items can be included in
    /// a single request — they are all submitted atomically to the same queue
    /// and job set.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use armada_client::{
    ///     ArmadaClient, JobRequestItemBuilder, JobSubmitRequest, StaticTokenProvider,
    /// };
    /// use armada_client::k8s::io::api::core::v1::PodSpec;
    ///
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// # let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("")).await?;
    /// let item = JobRequestItemBuilder::new()
    ///     .namespace("default")
    ///     .pod_spec(PodSpec { containers: vec![], ..Default::default() })
    ///     .build();
    ///
    /// let response = client
    ///     .submit(JobSubmitRequest {
    ///         queue: "my-queue".into(),
    ///         job_set_id: "my-job-set".into(),
    ///         job_request_items: vec![item],
    ///     })
    ///     .await?;
    ///
    /// for r in &response.job_response_items {
    ///     if r.error.is_empty() {
    ///         println!("submitted: {}", r.job_id);
    ///     } else {
    ///         eprintln!("rejected: {}", r.error);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`Error::Auth`] if the token provider fails.
    /// - [`Error::InvalidMetadata`] if the token contains invalid header characters.
    /// - [`Error::Grpc`] if the server returns a non-OK status.
    #[instrument(skip(self, request), fields(queue = %request.queue, job_set_id = %request.job_set_id))]
    pub async fn submit(&self, request: JobSubmitRequest) -> Result<JobSubmitResponse, Error> {
        let token = self.token_provider.token().await?;
        let mut req = tonic::Request::new(request);
        if !token.is_empty() {
            req.metadata_mut().insert("authorization", token.parse()?);
        }
        self.apply_timeout(&mut req);
        // `.clone()` on a tonic client is O(1) — it clones an Arc over the
        // shared channel, not the underlying connection.
        let resp = self.submit_client.clone().submit_jobs(req).await?;
        Ok(resp.into_inner())
    }

    /// List the jobs that meet the filters, in an order, a page at a time.
    ///
    /// # Arguments
    ///
    /// * `request.filters` — a job must meet every filter; none means every job.
    /// * `request.order` — how to order the jobs; unset means newest first.
    /// * `request.skip` — how many jobs to skip, for paging.
    /// * `request.take` — the most jobs to return, up to the server's limit.
    /// * `request.active_job_sets` — only jobs of job sets that are still active.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use armada_client::{ArmadaClient, ListJobsRequest, StaticTokenProvider};
    ///
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// # let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("")).await?;
    /// let response = client
    ///     .list_jobs(ListJobsRequest { take: 10, ..Default::default() })
    ///     .await?;
    /// for job in &response.jobs {
    ///     println!("{} {} {:?}", job.job_id, job.queue, job.state());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`Error::Auth`] if the token provider fails.
    /// - [`Error::InvalidMetadata`] if the token contains invalid header characters.
    /// - [`Error::Grpc`] if the server returns a non-OK status.
    #[instrument(skip(self, request))]
    pub async fn list_jobs(&self, request: ListJobsRequest) -> Result<ListJobsResponse, Error> {
        let token = self.token_provider.token().await?;
        let mut req = tonic::Request::new(request);
        if !token.is_empty() {
            req.metadata_mut().insert("authorization", token.parse()?);
        }
        self.apply_timeout(&mut req);
        let resp = self.jobs_client.clone().list_jobs(req).await?;
        Ok(resp.into_inner())
    }

    /// Get one job with everything that is known of it: its summary, and its
    /// details with its job spec and why its runs did not succeed.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use armada_client::{ArmadaClient, StaticTokenProvider};
    ///
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// # let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("")).await?;
    /// let response = client.get_job("01abc").await?;
    /// if let Some(job) = response.job {
    ///     println!("{} is {:?}", job.job_id, job.state());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`Error::Auth`] if the token provider fails.
    /// - [`Error::InvalidMetadata`] if the token contains invalid header characters.
    /// - [`Error::Grpc`] with `NOT_FOUND` if the server does not know the job.
    #[instrument(skip(self, job_id))]
    pub async fn get_job(&self, job_id: impl Into<String>) -> Result<GetJobResponse, Error> {
        let token = self.token_provider.token().await?;
        let mut req = tonic::Request::new(GetJobRequest {
            job_id: job_id.into(),
        });
        if !token.is_empty() {
            req.metadata_mut().insert("authorization", token.parse()?);
        }
        self.apply_timeout(&mut req);
        let resp = self.jobs_client.clone().get_job(req).await?;
        Ok(resp.into_inner())
    }

    /// Cancel one or more jobs.
    ///
    /// # Arguments
    ///
    /// * `request.queue` — Armada queue name.
    /// * `request.job_set_id` — Job set the jobs belong to.
    /// * `request.job_id` — Single job ID to cancel (legacy, optional).
    /// * `request.job_ids` — Multiple job IDs to cancel in one call.
    /// * `request.reason` — Human-readable cancellation reason (optional).
    ///
    /// # Example
    ///
    /// ```no_run
    /// use armada_client::{ArmadaClient, JobCancelRequest, StaticTokenProvider};
    ///
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// # let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("")).await?;
    /// let result = client
    ///     .cancel_jobs(JobCancelRequest {
    ///         queue: "my-queue".into(),
    ///         job_set_id: "my-job-set".into(),
    ///         job_ids: vec!["01abc".into(), "01def".into()],
    ///         reason: "no longer needed".into(),
    ///         ..Default::default()
    ///     })
    ///     .await?;
    ///
    /// println!("cancelled: {:?}", result.cancelled_ids);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`Error::Auth`] if the token provider fails.
    /// - [`Error::InvalidMetadata`] if the token contains invalid header characters.
    /// - [`Error::Grpc`] if the server returns a non-OK status.
    #[instrument(skip(self, request), fields(queue = %request.queue, job_set_id = %request.job_set_id))]
    pub async fn cancel_jobs(
        &self,
        request: JobCancelRequest,
    ) -> Result<CancellationResult, Error> {
        let token = self.token_provider.token().await?;
        let mut req = tonic::Request::new(request);
        if !token.is_empty() {
            req.metadata_mut().insert("authorization", token.parse()?);
        }
        self.apply_timeout(&mut req);
        let resp = self.submit_client.clone().cancel_jobs(req).await?;
        Ok(resp.into_inner())
    }

    /// Cancel all (or a filtered subset of) jobs in a job set.
    ///
    /// # Arguments
    ///
    /// * `request.queue` — Armada queue name.
    /// * `request.job_set_id` — Job set to cancel.
    /// * `request.filter` — Optional [`crate::JobSetFilter`] limiting cancellation to
    ///   jobs in specific states (e.g. only `Queued` and `Running`). Pass
    ///   `None` to cancel all non-terminal jobs.
    /// * `request.reason` — Human-readable cancellation reason (optional).
    ///
    /// # Example
    ///
    /// ```no_run
    /// use armada_client::{ArmadaClient, JobSetCancelRequest, JobSetFilter, JobState, StaticTokenProvider};
    ///
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// # let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("")).await?;
    /// client
    ///     .cancel_job_set(JobSetCancelRequest {
    ///         queue: "my-queue".into(),
    ///         job_set_id: "my-job-set".into(),
    ///         filter: Some(JobSetFilter {
    ///             states: vec![JobState::Queued as i32, JobState::Running as i32],
    ///         }),
    ///         reason: "aborting experiment".into(),
    ///     })
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`Error::Auth`] if the token provider fails.
    /// - [`Error::InvalidMetadata`] if the token contains invalid header characters.
    /// - [`Error::Grpc`] if the server returns a non-OK status.
    #[instrument(skip(self, request), fields(queue = %request.queue, job_set_id = %request.job_set_id))]
    pub async fn cancel_job_set(&self, request: JobSetCancelRequest) -> Result<(), Error> {
        let token = self.token_provider.token().await?;
        let mut req = tonic::Request::new(request);
        if !token.is_empty() {
            req.metadata_mut().insert("authorization", token.parse()?);
        }
        self.apply_timeout(&mut req);
        self.submit_client.clone().cancel_job_set(req).await?;
        Ok(())
    }

    /// Watch a job set, returning a stream of events.
    ///
    /// Opens a server-streaming gRPC call and returns a [`BoxStream`] that
    /// yields [`EventStreamMessage`] values as the server pushes them. The
    /// stream ends when the server closes the connection.
    ///
    /// **Reconnection is the caller's responsibility.** Store the last
    /// `message_id` you received and pass it back as `from_message_id` when
    /// reconnecting to avoid replaying events you have already processed.
    ///
    /// # Arguments
    ///
    /// * `queue` — Armada queue name.
    /// * `job_set_id` — Job set to watch.
    /// * `from_message_id` — Optional resume cursor. Pass `Some(id)` to
    ///   receive only events that occurred after `id`; pass `None` to receive
    ///   all events from the beginning.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use futures::StreamExt;
    /// use armada_client::{ArmadaClient, StaticTokenProvider};
    ///
    /// # async fn example() -> Result<(), armada_client::Error> {
    /// # let client = ArmadaClient::connect("http://localhost:50051", StaticTokenProvider::new("")).await?;
    /// let mut stream = client
    ///     .watch("my-queue", "my-job-set", None)
    ///     .await?;
    ///
    /// let mut last_id = String::new();
    /// while let Some(result) = stream.next().await {
    ///     match result {
    ///         Ok(msg) => {
    ///             last_id = msg.id.clone();
    ///             println!("event id={} message={:?}", msg.id, msg.message);
    ///         }
    ///         Err(e) => {
    ///             eprintln!("stream error: {e}");
    ///             break; // reconnect using `from_message_id: Some(last_id)`
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`Error::Auth`] if the token provider fails.
    /// - [`Error::InvalidMetadata`] if the token contains invalid header characters.
    /// - [`Error::Grpc`] if the server returns a non-OK status on the initial call.
    ///   The stream will not error simply because the job set does not exist yet —
    ///   it will wait for events, which avoids races when `watch` is called
    ///   immediately after `submit`.
    /// - Individual stream items may also be [`Err(Error::Grpc)`] if the server
    ///   sends a trailing error status.
    #[instrument(skip_all, fields(queue, job_set_id))]
    pub async fn watch(
        &self,
        queue: impl Into<String>,
        job_set_id: impl Into<String>,
        from_message_id: Option<String>,
    ) -> Result<BoxStream<'static, Result<EventStreamMessage, Error>>, Error> {
        let queue: String = queue.into();
        let job_set_id: String = job_set_id.into();
        tracing::Span::current()
            .record("queue", queue.as_str())
            .record("job_set_id", job_set_id.as_str());

        let token = self.token_provider.token().await?;
        let job_set_request = JobSetRequest {
            id: job_set_id,
            queue,
            from_message_id: from_message_id.unwrap_or_default(),
            // Keep the stream open for new events.
            watch: true,
            // Do not fail immediately if the job set does not exist yet — this
            // avoids a race between submit() and watch() where the server has
            // not yet created the job set by the time the watch RPC arrives.
            error_if_missing: false,
        };
        let mut req = tonic::Request::new(job_set_request);
        if !token.is_empty() {
            req.metadata_mut().insert("authorization", token.parse()?);
        }
        self.apply_timeout(&mut req);
        // `.clone()` on a tonic client is O(1) — it clones an Arc over the
        // shared channel, not the underlying connection.
        let stream = self
            .event_client
            .clone()
            .get_job_set_events(req)
            .await?
            .into_inner();
        Ok(Box::pin(stream.map(|r| r.map_err(Error::from))))
    }
}
