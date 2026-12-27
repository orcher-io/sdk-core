//! Asking the engine which runs a worker holds sessions for are no longer
//! open (`ExecutionService.CheckRuns`).

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use orcher_proto::orcher::v1::execution_service_client::ExecutionServiceClient;
use orcher_proto::orcher::v1::CheckRunsRequest;

use crate::client::connection::{ClientChannel, Connection};
use crate::worker::host::sessions::{RunCheck, RunsAnswer};

/// The most execution ids the engine takes in one question.
const MAX_PER_CALL: usize = 1_000;

/// How long one question may take.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Asks the engine over `CheckRuns`, as the worker's credentials allow.
pub(crate) struct EngineRunCheck {
    client: ExecutionServiceClient<ClientChannel>,
    namespace: String,
}

impl EngineRunCheck {
    pub(crate) fn new(connection: &Connection) -> Self {
        Self {
            client: ExecutionServiceClient::new(connection.authenticated()),
            namespace: connection.options().namespace.clone(),
        }
    }
}

impl RunCheck for EngineRunCheck {
    fn limit(&self) -> usize {
        MAX_PER_CALL
    }

    fn not_open(
        &self,
        execution_ids: Vec<String>,
    ) -> Pin<Box<dyn Future<Output = RunsAnswer> + Send>> {
        let mut client = self.client.clone();
        let mut request = tonic::Request::new(CheckRunsRequest {
            namespace: self.namespace.clone(),
            execution_ids,
            ..Default::default()
        });
        request.set_timeout(CALL_TIMEOUT);
        Box::pin(async move {
            match client.check_runs(request).await {
                Ok(answer) => RunsAnswer::NotOpen(
                    answer
                        .into_inner()
                        .closed_execution_ids
                        .into_iter()
                        .collect::<HashSet<_>>(),
                ),
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    RunsAnswer::Unsupported
                }
                Err(status) => RunsAnswer::Failed(crate::transport::clarify(status).to_string()),
            }
        })
    }
}
