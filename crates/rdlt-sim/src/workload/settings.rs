//! Schema settings as the simulation draws them, at the pipeline, each stream and each drift
//! column, and as an operator relaxes them after a refusal.

#[cfg(test)]
mod tests;

use rdlt_connector::Epoch;
use rdlt_engine::{Nested, OnUnsupported, SchemaPolicy, SchemaSettings, WriteMode};

use crate::rng::SplitMix64;

/// Schema settings at one level; a setting left `None` inherits from the level above.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Level {
    /// The schema policy.
    pub policy: Option<SchemaPolicy>,
    /// What happens to changes the destination cannot apply.
    pub on_unsupported: Option<OnUnsupported>,
    /// How nested values are stored.
    pub nested: Option<Nested>,
}

/// The settings one column resolves to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resolved {
    /// The schema policy.
    pub policy: SchemaPolicy,
    /// What happens to changes the destination cannot apply.
    pub on_unsupported: OnUnsupported,
    /// How nested values are stored.
    pub nested: Nested,
}

/// What an operator relaxed of a stream: after its runs were refused, frozen schemas now evolve,
/// refused changes take variant columns, a source whose read sealed none of its rows checkpoints
/// after its reads' last batch, and a stream no position resumes is reset with its tables; once no
/// phase is left to read them again, a source whose reads left rows after their last checkpoint
/// checkpoints after its reads' last batch too; and where it switched how a stream read in full
/// is read or written part way, how.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Relaxed {
    /// Whether `Freeze` became `Evolve`.
    pub frozen: bool,
    /// Whether `Refuse` became `VariantColumn`.
    pub refused: bool,
    /// The phase in which the source was mended to checkpoint after its reads' last batch.
    pub mended: Option<usize>,
    /// The phase in which the stream was reset with its tables.
    pub reset: Option<usize>,
    /// The phase in which a reset of the stream raced its runs, a run it raced reading it in full
    /// again once the reset ended the read it had completed.
    pub raced: Option<usize>,
    /// When a stream read in full was written anew, and how.
    pub rewritten: Option<Rewritten>,
    /// When a stream read in full was read incrementally part way through a phase.
    pub incremental: Option<Incremental>,
}

/// When and how an operator wrote a stream read in full anew: a replace appended, or an append
/// replaced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rewritten {
    /// Where it was written anew: the full reads of it the commits of sessions no newer than the
    /// switch completed were written as it was, those of a run it crashed among them, whose commit
    /// was on its way, and the rest anew.
    pub switch: Switch,
    /// How it is written from then on.
    pub write: WriteMode,
}

/// When an operator read a stream its runs read in full incrementally part way through a phase:
/// from then on in the phase, and no later, unless a refusal had it read in full again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Incremental {
    /// Where it was read so: where the full read it found left part way filled the stream's table,
    /// the incremental read took it on from its positions and ended it with its first commit.
    pub switch: Switch,
    /// The runs of its pipeline that had succeeded in the phase then, each having read it in full
    /// to its end.
    pub succeeded: u64,
    /// Whether the incremental read was refused `cursor_missing`, as the full read it found left
    /// fills a generation, and the operator read the stream in full again, as the refusal asks,
    /// which resumes that read.
    pub refused: bool,
}

/// Where an operator switched how a stream its runs read in full is read or written, once a run
/// had left a full read of it part way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Switch {
    /// The phase.
    pub phase: usize,
    /// The epoch of its pipeline's newest session then: a commit lands only while its session is
    /// the newest, so those of sessions no newer landed before any made after the switch.
    pub epoch: Epoch,
    /// The full reads of the stream completed in the phase then: where the sessions no newer than
    /// the switch completed no more, the read it found left part way stayed so.
    pub completed: usize,
}

impl Level {
    /// Settings drawn from `rng`, each set about a third of the time: for a `column`, never to
    /// normalize, and otherwise to normalize only where `normalize`.
    pub(crate) fn draw(rng: &mut SplitMix64, column: bool, normalize: bool) -> Self {
        let policy = rng.chance(400).then(|| match rng.below(10) {
            0..=3 => SchemaPolicy::Evolve,
            4 | 5 => SchemaPolicy::Freeze,
            6 | 7 => SchemaPolicy::DiscardRow,
            _ => SchemaPolicy::DiscardValue,
        });
        let on_unsupported = rng.chance(300).then(|| {
            if rng.chance(500) {
                OnUnsupported::Refuse
            } else {
                OnUnsupported::VariantColumn
            }
        });
        let nested = rng.chance(300).then(|| match rng.below(3) {
            0 => Nested::Native,
            1 => Nested::Json,
            _ if column || !normalize => Nested::Native,
            _ => super::normalized(rng),
        });
        Self {
            policy,
            on_unsupported,
            nested,
        }
    }

    /// These settings as the engine takes them.
    pub fn engine(self) -> SchemaSettings {
        let mut settings = SchemaSettings::new();
        if let Some(policy) = self.policy {
            settings = settings.policy(policy);
        }
        if let Some(on_unsupported) = self.on_unsupported {
            settings = settings.on_unsupported(on_unsupported);
        }
        if let Some(nested) = self.nested {
            settings = settings.nested(nested);
        }
        settings
    }

    /// These settings as `relaxed` leaves them.
    #[must_use]
    pub fn relaxed(self, relaxed: Relaxed) -> Self {
        Self {
            policy: self.policy.map(|policy| match policy {
                SchemaPolicy::Freeze if relaxed.frozen => SchemaPolicy::Evolve,
                other => other,
            }),
            on_unsupported: self.on_unsupported.map(|on| match on {
                OnUnsupported::Refuse if relaxed.refused => OnUnsupported::VariantColumn,
                other => other,
            }),
            nested: self.nested,
        }
    }

    /// The level above, `parent`, as this one relaxed by `relaxed` would inherit it: a setting
    /// this level leaves unset that relaxing changes in `parent` is set here.
    #[must_use]
    pub fn relaxing(self, parent: Self, relaxed: Relaxed) -> Self {
        let own = self.relaxed(relaxed);
        let inherited = parent.relaxed(relaxed);
        Self {
            policy: own.policy.or((inherited.policy != parent.policy)
                .then_some(inherited.policy)
                .flatten()),
            on_unsupported: own
                .on_unsupported
                .or((inherited.on_unsupported != parent.on_unsupported)
                    .then_some(inherited.on_unsupported)
                    .flatten()),
            nested: own.nested,
        }
    }
}

/// The settings `levels`, most specific first, resolve to: each from the first level setting it,
/// and the default where none does.
pub(crate) fn resolve(levels: &[Level]) -> Resolved {
    Resolved {
        policy: levels
            .iter()
            .find_map(|level| level.policy)
            .unwrap_or_default(),
        on_unsupported: levels
            .iter()
            .find_map(|level| level.on_unsupported)
            .unwrap_or_default(),
        nested: levels
            .iter()
            .find_map(|level| level.nested)
            .unwrap_or_default(),
    }
}
