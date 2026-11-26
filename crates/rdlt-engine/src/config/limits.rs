//! The limits an engine's configuration admits within, and the least memory it may be given.

use rdlt_wire::Limits;

use super::{EngineConfig, EngineConfigBuilder};
use crate::budget::{Shares, admitted, least};
use crate::error::{Error, codes};
use crate::limits::TABLE_RECORDS;

impl EngineConfig {
    /// The limits on what connectors send that this configuration admits: the lesser, for each
    /// limit, of the limit configured and of what the memory budget's shares hold.
    ///
    /// A host advertises them at its handshake, so a connector cuts and bounds what it sends to
    /// what will be admitted, and a source in the engine's process is held to them where it
    /// emits. The engine refuses for its budget only what passes them, and what a push within
    /// them becomes beyond one request: a row its table widens, or JSON whose batches take more
    /// than a request beyond twice its text.
    pub fn limits(&self) -> Limits {
        let shares = Shares::of(self.memory.get());
        self.limits.lesser(&admitted(shares, self.partitions.get()))
    }

    /// Bytes: the most a pipeline's stored state may hold decoded in an open's answer, and a
    /// commit's request: [`Limits::state_bytes`] of [`EngineConfig::limits`], which the host
    /// advertises and the control share of the memory budget holds.
    pub fn state_limit(&self) -> u64 {
        self.limits().state_bytes
    }

    /// Tables: the most child tables a normalized stream's table may have: the lesser of
    /// [`GrowthLimits::child_tables`](super::GrowthLimits::child_tables) and as many tables of a
    /// few columns as the stored state limit holds, so their records never take it all.
    pub fn child_table_limit(&self) -> usize {
        let held = usize::try_from(self.state_limit() / TABLE_RECORDS).unwrap_or(usize::MAX);
        self.growth.child_tables().get().min(held.max(1))
    }

    /// Bytes: the least memory from which every memory upward admits what the protocol lets no
    /// peer go below, for a configuration reading `partitions` partitions at once, up to
    /// [`MAX_PLAN_PARTITIONS`](rdlt_connector::limits::MAX_PLAN_PARTITIONS), the most a
    /// configuration reads, while the memory a byte below does not.
    ///
    /// It is the same from eighteen partitions to sixty-three, as the reads that are not followed
    /// read no more at once than the parts what reads keep is divided into. From sixty-four, the
    /// cursors' share must hold a cursor of the protocol's least,
    /// [`MIN_CURSOR_BYTES`](rdlt_wire::limits::MIN_CURSOR_BYTES), with its seal, in two slots a
    /// partition and two more: 576 KiB of memory a partition, so the default 256 MiB reads 454 at
    /// most.
    pub fn least_memory(partitions: usize) -> u64 {
        least(partitions)
    }

    /// Checks that the memory budget admits the least limits the protocol lets a peer set, its
    /// frame, dictionary and cursor limits among them.
    ///
    /// # Errors
    ///
    /// A `Config` error coded `memory_below_minimum`, naming the least memory that does.
    pub(super) fn admit_memory(&self) -> Result<(), Error> {
        let (memory, partitions) = (self.memory.get(), self.partitions.get());
        let least = least(partitions);
        if memory >= least {
            return Ok(());
        }
        Err(Error::config(format!(
            "memory of {memory} bytes admits less than the least limits the protocol lets a peer \
             set with {partitions} partitions read at once: the least memory that does is {least} \
             bytes"
        ))
        .with_code(codes::MEMORY_BELOW_MINIMUM))
    }
}

impl EngineConfigBuilder {
    /// The limits on what connectors send (default: the protocol's); each is lowered to what
    /// the memory budget admits, as [`EngineConfig::limits`] gives them.
    #[must_use]
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = Some(limits);
        self
    }
}
