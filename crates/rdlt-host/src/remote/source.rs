//! The engine's source for a connector served on the other end of a connection.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use rdlt_connector::wire::{INVALID_MESSAGE, Invalid, v1};
use rdlt_connector::{
    BoxFuture, Catalog, ConnectorError, ConnectorErrorKind, Cursor, PartitionId, PartitionPlan,
    PartitionSink, ReadRequest, Source, StreamName, StreamState,
};

use super::{Connection, read};

/// A source served on the other end of a connection.
#[derive(Debug)]
pub struct RemoteSource {
    connection: Arc<Connection>,
}

impl RemoteSource {
    /// The source `connection` handshook for.
    pub fn new(connection: Arc<Connection>) -> Self {
        Self { connection }
    }
}

/// `invalid`, a message the connector sent that does not decode, as the error it is.
pub(super) fn invalid(invalid: &Invalid) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Internal,
        format!("the connector sent an invalid message: {invalid}"),
    )
    .with_code(INVALID_MESSAGE)
}

/// The partitions of the report of `cursors` that a source answered it did not apply, as `named`
/// names them: each one of the report's, once.
fn unsent(
    cursors: &[(PartitionId, Cursor)],
    named: Vec<String>,
) -> Result<Vec<PartitionId>, Invalid> {
    let reported: BTreeMap<&str, &PartitionId> = cursors
        .iter()
        .map(|(partition, _)| (partition.as_str(), partition))
        .collect();
    let mut unsent = BTreeSet::new();
    for name in named {
        let partition = reported
            .get(name.as_str())
            .ok_or(Invalid::Unknown("unsent partition"))?;
        if !unsent.insert(*partition) {
            return Err(Invalid::Duplicate("unsent partition"));
        }
    }
    Ok(unsent.into_iter().cloned().collect())
}

impl Source for RemoteSource {
    fn check(&self) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        Box::pin(async move {
            let (connection, deadline) =
                (&self.connection, self.connection.options.deadlines.check);
            let mut client = connection.client.control.clone();
            connection
                .call(deadline, "the check", client.check(v1::CheckRequest {}))
                .await?;
            Ok(())
        })
    }

    fn discover(&self) -> BoxFuture<'_, rdlt_connector::Result<Catalog>> {
        Box::pin(async move {
            let (connection, deadline) =
                (&self.connection, self.connection.options.deadlines.discover);
            let mut client = connection.client.catalog.clone();
            let catalog = connection
                .call(
                    deadline,
                    "the discovery",
                    client.discover(v1::DiscoverRequest {}),
                )
                .await?;
            Catalog::try_from(catalog).map_err(|error| invalid(&error))
        })
    }

    fn plan<'a>(
        &'a self,
        stream: &'a StreamName,
        state: &'a StreamState,
    ) -> BoxFuture<'a, rdlt_connector::Result<PartitionPlan>> {
        Box::pin(async move {
            let (connection, deadline) = (&self.connection, self.connection.options.deadlines.plan);
            let mut client = connection.client.state.clone();
            let request = v1::PlanRequest {
                stream: Some(v1::StreamName::from(stream)),
                state: Some(v1::StreamState::from(state)),
            };
            let planned = connection
                .call(deadline, "the plan", client.plan(request))
                .await?;
            PartitionPlan::try_from(planned).map_err(|error| invalid(&error))
        })
    }

    fn read(
        &self,
        request: ReadRequest,
        sink: PartitionSink,
    ) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        Box::pin(read::run(&self.connection, request, sink))
    }

    fn committed<'a>(
        &'a self,
        stream: &'a StreamName,
        cursors: &'a [(PartitionId, Cursor)],
    ) -> BoxFuture<'a, rdlt_connector::Result<Vec<PartitionId>>> {
        Box::pin(async move {
            // Reporting committed cursors has no deadline of its own; it takes a commit's.
            let (connection, deadline) =
                (&self.connection, self.connection.options.deadlines.commit);
            let mut client = connection.client.control.clone();
            let request = v1::CommittedRequest {
                stream: Some(v1::StreamName::from(stream)),
                cursors: cursors
                    .iter()
                    .map(|(partition, cursor)| v1::CommittedCursor {
                        partition: partition.as_str().to_owned(),
                        cursor: Some(v1::Cursor::from(cursor)),
                    })
                    .collect(),
            };
            let answered = connection
                .call(deadline, "the committed report", client.committed(request))
                .await?;
            unsent(cursors, answered.unsent).map_err(|error| invalid(&error))
        })
    }

    fn max_calls(&self) -> Option<NonZeroUsize> {
        Some(super::CALLS)
    }
}
