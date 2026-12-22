//! Request/response client used by the CLI (and by integration tests).

use anyhow::{bail, Result};
use tokio::io::{ReadHalf, WriteHalf};

use crate::protocol::{
    features, read_msg, send_msg, ArtifactStats, DataPurpose, JobId, JobSpec, JobView, Msg,
    TaskView, WorkerView, PROTOCOL_VERSION,
};
use crate::tokens::{WorkerRef, WorkerTokenInfo};
use crate::transfer::Connector;
use crate::transport::{self, ClientStream};

/// The coordinator answered a request with `Msg::Error`: it received the
/// request and refused it. Every other request error (I/O, timeout, closed
/// connection) leaves open whether the coordinator acted on it.
#[derive(Debug)]
pub struct ServerError(pub String);

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ServerError {}

pub struct Client {
    rd: ReadHalf<ClientStream>,
    wr: WriteHalf<ClientStream>,
    features: Vec<String>,
    addr: String,
    fingerprint: String,
    token: String,
}

impl Client {
    /// Connects over TLS, pinning the coordinator's certificate
    /// `fingerprint`, and authenticates with the admin `token`.
    pub async fn connect(addr: &str, fingerprint: &str, token: &str) -> Result<Self> {
        let stream = transport::connect(addr, fingerprint).await?;
        let (rd, wr) = tokio::io::split(stream);
        let mut c = Self {
            rd,
            wr,
            features: Vec::new(),
            addr: addr.to_string(),
            fingerprint: fingerprint.to_string(),
            token: token.to_string(),
        };
        let hello = Msg::HelloClient {
            version: PROTOCOL_VERSION,
            token: token.to_string(),
        };
        match c.request(hello).await? {
            Msg::Welcome { features, .. } => {
                c.features = features;
                Ok(c)
            }
            Msg::Rejected { reason } => bail!("coordinator rejected client: {reason}"),
            other => bail!("unexpected handshake reply: {other:?}"),
        }
    }

    /// Every feature the coordinator announced (see [`features`]).
    pub fn features(&self) -> &[String] {
        &self.features
    }

    /// Did the coordinator announce `feature` (see [`features`])? Always
    /// false for a 1.0.0 coordinator.
    pub fn supports(&self, feature: &str) -> bool {
        self.features.iter().any(|f| f == feature)
    }

    /// Is `job` finished in the strongest sense this coordinator can report:
    /// finished and committed (`durable`), or just finished when talking to a
    /// 1.0.0 coordinator, which does not report durability.
    pub fn is_complete(&self, job: &JobView) -> bool {
        job.finished && (job.durable || !self.supports(features::DURABLE_COMPLETION))
    }

    async fn request(&mut self, msg: Msg) -> Result<Msg> {
        send_msg(&mut self.wr, &msg).await?;
        match read_msg(&mut self.rd).await? {
            Some(Msg::Error { message }) => Err(ServerError(message).into()),
            Some(m) => Ok(m),
            None => bail!("coordinator closed the connection"),
        }
    }

    pub async fn submit(&mut self, job: JobSpec) -> Result<(JobId, usize)> {
        self.submit_with_id(job, None).await
    }

    /// Submits with an optional idempotency key: resubmitting with the same
    /// key returns the already committed job instead of creating a second
    /// one (if the coordinator [`supports`](Self::supports)
    /// `idempotent_submit`; a 1.0.0 coordinator ignores the key).
    ///
    /// A job asking for GPUs is refused locally unless the coordinator
    /// announced `gpus` (see [`Self::require_gpus`]).
    pub async fn submit_with_id(
        &mut self,
        job: JobSpec,
        request_id: Option<String>,
    ) -> Result<(JobId, usize)> {
        if job.gpus > 0 || job.vram_mb > 0 {
            self.require_gpus()?;
        }
        if !job.after.is_empty() || !job.inputs_from.is_empty() {
            self.require_dependencies()?;
        }
        if !job.isolation.is_native() || job.broker.is_some() {
            // Checked on the connection that submits: an older coordinator
            // would drop the isolation fields and run the tasks natively.
            self.require_isolation()?;
        }
        if job.isolation.needs_tiers() || job.workspace_copy.is_some() {
            self.require_isolation_tiers()?;
        }
        if job.service.is_some() {
            // An older coordinator would run each replica once, as a task.
            self.require_services()?;
        }
        match self.request(Msg::Submit { job, request_id }).await? {
            Msg::Submitted { id, tasks } => Ok((id, tasks)),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    /// Workers, jobs (unfinished first, capped) and how many jobs were left out.
    pub async fn status(&mut self) -> Result<(Vec<WorkerView>, Vec<JobView>, usize)> {
        match self.request(Msg::Status).await? {
            Msg::StatusReport {
                workers,
                jobs,
                jobs_omitted,
            } => Ok((workers, jobs, jobs_omitted)),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    /// Job summary only (cheap; used for progress polling).
    pub async fn job(&mut self, id: JobId) -> Result<JobView> {
        Ok(self.job_tasks(id, false, false, Some(0)).await?.0)
    }

    /// Job summary plus a page of tasks. The bool is true when the server
    /// left tasks out (it caps page size so reports fit in one frame).
    pub async fn job_tasks(
        &mut self,
        id: JobId,
        failed_only: bool,
        output: bool,
        limit: Option<usize>,
    ) -> Result<(JobView, Vec<TaskView>, bool)> {
        self.job_tasks_from(id, failed_only, output, 0, limit).await
    }

    /// [`Self::job_tasks`] skipping the first `offset` matching tasks. A
    /// non-zero offset needs the `artifacts` feature (1.1); older
    /// coordinators ignore it.
    pub async fn job_tasks_from(
        &mut self,
        id: JobId,
        failed_only: bool,
        output: bool,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<(JobView, Vec<TaskView>, bool)> {
        let q = Msg::JobQuery {
            id,
            tasks: limit != Some(0),
            failed_only,
            output,
            limit,
            offset,
        };
        match self.request(q).await? {
            Msg::JobReport {
                job,
                tasks,
                truncated,
            } => Ok((job, tasks, truncated)),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    /// Fails unless the coordinator announced the 1.1 `artifacts` feature:
    /// an older coordinator would drop the artifact fields of a job (and
    /// close the connection on an artifact request).
    pub fn require_artifacts(&self) -> Result<()> {
        if !self.supports(features::ARTIFACTS) {
            bail!(
                "this coordinator does not support artifacts (--input, --collect, fetch); \
                 it must run ComputeMesh 1.1 or newer"
            );
        }
        Ok(())
    }

    /// Fails unless the coordinator announced the 1.2 `gpus` feature: an
    /// older coordinator would ignore `--gpus` and run the task on any
    /// machine, without reserving a device.
    pub fn require_gpus(&self) -> Result<()> {
        if !self.supports(features::GPUS) {
            bail!(
                "this coordinator does not support GPU reservations (--gpus, --vram); \
                 it must run ComputeMesh 1.2 or newer"
            );
        }
        Ok(())
    }

    /// Fails unless the coordinator announced the `services` feature: an
    /// older coordinator would run a service once, as a plain job.
    pub fn require_services(&self) -> Result<()> {
        if !self.supports(features::SERVICES) {
            bail!(
                "this coordinator does not support services; it must run ComputeMesh 1.3 or newer"
            );
        }
        Ok(())
    }

    /// Fails unless the coordinator announced the 1.3 `isolation` feature:
    /// an older coordinator would drop `--isolation broker` and run the
    /// tasks natively, as the worker's user.
    pub fn require_isolation(&self) -> Result<()> {
        if !self.supports(features::ISOLATION) {
            bail!(
                "this coordinator does not support execution backends (--isolation); \
                 it must run ComputeMesh 1.3 or newer"
            );
        }
        Ok(())
    }

    /// Fails unless the coordinator announced `isolation_tiers` (proposal,
    /// ADR 0005): one from before it knows neither `--isolation container`
    /// nor `microvm`, and would drop what the job says about its copied
    /// workspace.
    pub fn require_isolation_tiers(&self) -> Result<()> {
        if !self.supports(features::ISOLATION_TIERS) {
            bail!(
                "this coordinator does not know the container and microvm isolation tiers; \
                 upgrade it (the job is not sent, and never runs in another tier instead)"
            );
        }
        Ok(())
    }

    /// Fails unless the coordinator announced the `dependencies` feature:
    /// an older coordinator would drop `after` / `inputs_from` and run the
    /// job at once, before its dependencies finished.
    pub fn require_dependencies(&self) -> Result<()> {
        if !self.supports(features::DEPENDENCIES) {
            bail!(
                "this coordinator does not support job dependencies (--after, --inputs-from); \
                 it would run the job immediately. Upgrade the coordinator to a ComputeMesh \
                 release with dependency support"
            );
        }
        Ok(())
    }

    /// Where to open admin data connections to this coordinator.
    pub fn data_connector(&self) -> Connector {
        Connector {
            addr: self.addr.clone(),
            fingerprint: self.fingerprint.clone(),
            token: self.token.clone(),
            purpose: DataPurpose::Admin,
        }
    }

    /// Hub store statistics (`artifacts` feature required).
    pub async fn artifact_status(&mut self) -> Result<ArtifactStats> {
        self.require_artifacts()?;
        match self.request(Msg::ArtifactStatus).await? {
            Msg::ArtifactStatusReport { stats } => Ok(stats),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    /// Deletes unpinned hub blobs idle for at least `min_idle_secs`;
    /// returns `(deleted, freed_bytes, remaining_bytes)`.
    pub async fn artifact_gc(&mut self, min_idle_secs: u64) -> Result<(usize, u64, u64)> {
        self.require_artifacts()?;
        match self.request(Msg::ArtifactGc { min_idle_secs }).await? {
            Msg::ArtifactGcReport {
                deleted,
                freed_bytes,
                remaining_bytes,
            } => Ok((deleted, freed_bytes, remaining_bytes)),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    /// Fails unless the coordinator announced `worker_tokens`: an older one
    /// would close the connection on a token request.
    pub fn require_worker_tokens(&self) -> Result<()> {
        if !self.supports(features::WORKER_TOKENS) {
            bail!(
                "this coordinator does not support per-worker tokens (cmesh token); \
                 it must run a ComputeMesh release newer than 1.1"
            );
        }
        Ok(())
    }

    /// Issues a worker token; returns the token (shown only this once) and
    /// its description.
    pub async fn token_create(
        &mut self,
        name: Option<String>,
        expires_secs: Option<u64>,
    ) -> Result<(String, WorkerTokenInfo)> {
        self.require_worker_tokens()?;
        match self
            .request(Msg::TokenCreate { name, expires_secs })
            .await?
        {
            Msg::TokenCreated { token, info } => Ok((token, info)),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    /// Worker tokens, whether the shared token is accepted, and the workers
    /// connected with the shared token.
    pub async fn token_list(&mut self) -> Result<(Vec<WorkerTokenInfo>, bool, Vec<WorkerRef>)> {
        self.require_worker_tokens()?;
        match self.request(Msg::TokenList).await? {
            Msg::TokenListReport {
                tokens,
                shared_token_enabled,
                shared_token_workers,
            } => Ok((tokens, shared_token_enabled, shared_token_workers)),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    /// Revokes a worker token by id or name; returns it and how many worker
    /// sessions were disconnected.
    pub async fn token_revoke(&mut self, token: &str) -> Result<(WorkerTokenInfo, usize)> {
        self.require_worker_tokens()?;
        let req = Msg::TokenRevoke {
            token: token.to_string(),
        };
        match self.request(req).await? {
            Msg::TokenRevoked { info, disconnected } => Ok((info, disconnected)),
            other => bail!("unexpected reply: {other:?}"),
        }
    }

    pub async fn cancel(&mut self, id: JobId) -> Result<()> {
        match self.request(Msg::CancelJob { id }).await? {
            Msg::Ok => Ok(()),
            other => bail!("unexpected reply: {other:?}"),
        }
    }
}
