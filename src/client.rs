//! Request/response client used by the CLI (and by integration tests).

use anyhow::{bail, Result};
use tokio::io::{ReadHalf, WriteHalf};

use crate::protocol::{
    read_msg, send_msg, JobId, JobSpec, JobView, Msg, TaskView, WorkerView, PROTOCOL_VERSION,
};
use crate::transport::{self, ClientStream};

pub struct Client {
    rd: ReadHalf<ClientStream>,
    wr: WriteHalf<ClientStream>,
}

impl Client {
    /// Connects over TLS, pinning the coordinator's certificate
    /// `fingerprint`, and authenticates with the admin `token`.
    pub async fn connect(addr: &str, fingerprint: &str, token: &str) -> Result<Self> {
        let stream = transport::connect(addr, fingerprint).await?;
        let (rd, wr) = tokio::io::split(stream);
        let mut c = Self { rd, wr };
        let hello = Msg::HelloClient {
            version: PROTOCOL_VERSION,
            token: token.to_string(),
        };
        match c.request(hello).await? {
            Msg::Welcome { .. } => Ok(c),
            Msg::Rejected { reason } => bail!("coordinator rejected client: {reason}"),
            other => bail!("unexpected handshake reply: {other:?}"),
        }
    }

    async fn request(&mut self, msg: Msg) -> Result<Msg> {
        send_msg(&mut self.wr, &msg).await?;
        match read_msg(&mut self.rd).await? {
            Some(Msg::Error { message }) => bail!("{message}"),
            Some(m) => Ok(m),
            None => bail!("coordinator closed the connection"),
        }
    }

    pub async fn submit(&mut self, job: JobSpec) -> Result<(JobId, usize)> {
        match self.request(Msg::Submit { job }).await? {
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
        let q = Msg::JobQuery {
            id,
            tasks: limit != Some(0),
            failed_only,
            output,
            limit,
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

    pub async fn cancel(&mut self, id: JobId) -> Result<()> {
        match self.request(Msg::CancelJob { id }).await? {
            Msg::Ok => Ok(()),
            other => bail!("unexpected reply: {other:?}"),
        }
    }
}
