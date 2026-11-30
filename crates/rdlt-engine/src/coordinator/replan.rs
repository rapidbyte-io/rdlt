//! Planning a following run's streams again as it reads: partitions the source adds start, ones
//! that ended and are not done read again from where they were committed, and ones the source no
//! longer names stop.

use std::collections::BTreeSet;

use rdlt_connector::{Partition, PartitionId, PartitionPlan};

use super::phases::named;
use super::{Coordinator, PartitionRun};
use crate::error::Error;
use crate::partition::resumed;

impl Coordinator {
    /// Plans each stream that tracks its partitions again, unless the attempt is stopping, and
    /// refuses the attempt where the plans name more followed unbounded partitions than their
    /// places.
    ///
    /// The places are counted once every stream is planned: a stream planned before another that
    /// dropped a partition its source no longer names would count that partition still.
    pub(super) async fn replan(&mut self) -> Result<(), Error> {
        if self.stopping {
            return Ok(());
        }
        for stream in 0..self.parts.streams.len() {
            if self.parts.streams[stream].phases.is_some() {
                self.replan_stream(stream).await?;
            }
        }
        self.within_places()
    }

    /// Whether a re-plan commits first, under a policy with no interval: a read that ended, at its
    /// end or at a plan's stop, has seals waiting, which nothing else takes before the rows or
    /// bytes the policy allows, and its partition is read again, or its place given up, only once
    /// they commit.
    pub(super) fn ends_wait(&self) -> bool {
        !self.stopping
            && self.parts.policy.every().is_none()
            && self
                .sealing
                .iter()
                .any(|index| self.parts.partitions[*index].ended)
    }

    /// Refuses the attempt where the followed unbounded reads its streams' plans name, running or
    /// waiting for a place, are more than the places: a read a plan stopped holds its place only
    /// until its stop ends it.
    fn within_places(&self) -> Result<(), Error> {
        let following = self.parts.partitions.iter().filter(|run| run.follows());
        for (index, run) in following.enumerate() {
            let stream = &self.parts.streams[run.stream].name;
            self.parts.slots.admit(stream, &run.id, index + 1)?;
        }
        Ok(())
    }

    /// Plans `stream` again: a plan of the same phase is read as it now says, its phase's latest
    /// plan, and one naming a new phase waits for the next commit to begin it.
    ///
    /// Phases begin only after a commit, which takes every seal the coordinator has seen: a phase
    /// begun here could leave a seal of the last one to commit after it, recording a position of
    /// the phase before. A stop asked for while the source plans leaves the stream as it was: a
    /// stopping attempt starts nothing more.
    pub(super) async fn replan_stream(&mut self, stream: usize) -> Result<(), Error> {
        let planned = tokio::select! {
            biased;
            // A stop request comes before the plan, as it comes before more data.
            () = self.parts.stop.cancelled() => return Ok(()),
            planned = self.plan_stream(stream) => planned?,
        };
        let run = &mut self.parts.streams[stream];
        let Some(phases) = run.phases.as_mut() else {
            return Ok(());
        };
        phases.settled = false;
        match planned.phase {
            Some(next) if Some(next) != phases.phase => Ok(()),
            _ => {
                run.named = named(&planned);
                self.rebalance(stream, &planned)
            }
        }
    }

    /// Reads `stream`'s phase as `planned` says: running partitions it no longer names stop, and
    /// each it names that is neither running nor done starts from its committed position, or
    /// from the beginning, as initial planning starts it: a plan's starts place only a new
    /// phase's partitions.
    ///
    /// A partition whose end is not yet committed waits for the next plan: read again from its
    /// committed position, it would read again what its end seals.
    fn rebalance(&mut self, stream: usize, planned: &PartitionPlan) -> Result<(), Error> {
        let Some(phases) = &self.parts.streams[stream].phases else {
            return Ok(());
        };
        let named: BTreeSet<&PartitionId> = planned.partitions.iter().map(Partition::id).collect();
        let template = phases.template.clone();
        let committed = phases.committed.clone();
        let mut dropped = BTreeSet::new();
        let mut retired = Vec::new();
        for (id, index) in &phases.reading {
            if named.contains(id) {
                continue;
            }
            // Ended or not, a partition the plan no longer names lags no more.
            dropped.insert(id.clone());
            let run = &self.parts.partitions[*index];
            if !run.ended {
                run.stop.cancel();
            } else if !self.sealing.contains(index) {
                // Its end committed, its place is free for another.
                retired.push(id.clone());
            }
        }
        let partitions = &self.parts.partitions;
        let unsettled: BTreeSet<&PartitionId> = phases
            .reading
            .iter()
            .filter(|(_, index)| !partitions[**index].ended)
            .map(|(id, _)| id)
            .chain(
                self.sealing
                    .iter()
                    .map(|index| &partitions[*index])
                    .filter(|run| run.stream == stream)
                    .map(|run| &run.id),
            )
            .collect();
        let name = &self.parts.streams[stream].name;
        let mut starts = Vec::new();
        for partition in &planned.partitions {
            if unsettled.contains(partition.id()) {
                continue;
            }
            let position = committed.get(partition.id());
            starts.extend(resumed(name, partition.clone(), position, template.read)?);
        }
        if let Some(phases) = self.parts.streams[stream].phases.as_mut() {
            for id in retired {
                self.retired.extend(phases.reading.remove(&id));
            }
        }
        for (partition, cursor) in starts {
            self.launch(stream, &template, partition, cursor)?;
        }
        self.forget_lag(stream, Some(&dropped));
        Ok(())
    }
}

impl PartitionRun {
    /// Whether the partition's read holds or waits for a place its stream's plans name it for: a
    /// followed read neither ended nor asked to stop.
    fn follows(&self) -> bool {
        self.followed && !self.ended && !self.stop.is_cancelled()
    }
}
