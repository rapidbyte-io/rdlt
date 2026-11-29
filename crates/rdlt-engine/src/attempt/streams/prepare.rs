//! Preparing a stream's table at the destination before anything is read: its changes resolved
//! first, with every other stream's, then applied.

use rdlt_connector::TableSchema;

use crate::error::Error;
use crate::normalize::{self, Shape};
use crate::table::{Incoming, Tables};

/// What preparing a stream's table applies: the table, its declared columns, and its child
/// tables, each with the columns its declared array brings, where it brings any.
pub(super) struct Preparing {
    index: usize,
    declared: Option<Incoming>,
    /// The recorded child tables first, then the declared ones new to the stream's table.
    children: Vec<(usize, Option<Incoming>)>,
}

/// Resolves what preparing the stream's table at `index` for its `declared` schema, normalized as
/// `shape` says, changes, applying none of it: its child tables, recorded and declared, added,
/// the recorded ones first, so they count toward the limit a declared one new to the table is
/// admitted under, and every change of its own table's and theirs refused that their policy, the
/// destination's capabilities or a table's column limit refuses.
pub(super) async fn resolve(
    tables: &Tables,
    index: usize,
    declared: Option<&TableSchema>,
    shape: Option<&Shape>,
) -> Result<Preparing, Error> {
    let mut arrays = Vec::new();
    let declared = match declared {
        Some(declared) => {
            let incoming = match shape {
                Some(shape) => {
                    let made = normalize::declared::children(declared, shape)?;
                    arrays = tables.declared_children(index, made)?;
                    normalize::declared::root_columns(declared, shape)?
                }
                None => Incoming::declared(declared.clone()),
            };
            tables.resolves(index, &incoming)?;
            Some(incoming)
        }
        None => None,
    };
    let mut children: Vec<(usize, Option<Incoming>)> = Vec::new();
    for path in tables.recorded_children(index) {
        let child = tables.planned_child(index, &path).await?;
        children.push((child, None));
    }
    for (path, incoming) in arrays {
        let child = tables.planned_child(index, &path).await?;
        tables.resolves(child, &incoming)?;
        match children.iter_mut().find(|(at, _)| *at == child) {
            Some(recorded) => recorded.1 = Some(incoming),
            None => children.push((child, Some(incoming))),
        }
    }
    Ok(Preparing {
        index,
        declared,
        children,
    })
}

/// Applies `preparing` at the destination: the table fitted to its declared columns, its
/// generation created and its meta columns added, then each child table's generation created and
/// the table fitted to its declared array's columns.
pub(super) async fn prepare(tables: &Tables, preparing: &Preparing) -> Result<(), Error> {
    let index = preparing.index;
    if let Some(incoming) = &preparing.declared {
        tables.fit(index, incoming).await?;
    }
    tables.create_generation(index).await?;
    tables.add_meta_columns(index).await?;
    for (child, incoming) in &preparing.children {
        tables.create_generation(*child).await?;
        if let Some(incoming) = incoming {
            tables.fit(*child, incoming).await?;
        }
    }
    Ok(())
}
