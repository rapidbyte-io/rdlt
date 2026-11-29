//! The child tables of normalized streams: added as their first rows arrive, admitted by the
//! stream's policy, and listed for the commits of merge streams.

use std::sync::Arc;

use rdlt_connector::{
    ChildTable, ColumnPath, RootKey, SchemaVersion, StreamName, TablePath, TableRef,
};

use super::super::model::Model;
use super::Tables;
use crate::error::{Error, codes};
use crate::naming::levels;
use crate::normalize::declared::Child;
use crate::policy::SchemaPolicy;

/// What becomes of rows for a child table that may be new.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// The table is added, or exists, and takes them.
    Add,
    /// The stream's schema is frozen: the rows fail the stream.
    Refuse,
    /// The stream discards values that would change its schema: the rows are dropped, and
    /// counted as discarded values.
    Discard,
    /// The stream discards rows that would change its schema: the rows are dropped with the
    /// parent rows holding them, and those parents' other descendants.
    DiscardParents,
    /// No table can be named after the array's path, a key of the source's being empty, too long
    /// or holding a control character: the rows fail the stream.
    Unnamable,
}

impl Tables {
    /// The child table at `path` below the table `root`, added at its committed schema, with its
    /// replace generation, the first time it is asked for.
    pub(crate) async fn child(&self, root: usize, path: &[Arc<str>]) -> Result<usize, Error> {
        let key = (root, path.to_vec());
        if let Some(index) = self.children.lock().get(&key) {
            return Ok(*index);
        }
        let _adding = self.adding.lock().await;
        if let Some(index) = self.children.lock().get(&key) {
            return Ok(*index);
        }
        let index = self.new_child(root, path)?;
        self.create_generation(index).await?;
        self.children.lock().insert(key, index);
        Ok(index)
    }

    /// The child table at `path` below the table `root`, added as [`Tables::child`] adds it but
    /// for its replace generation: planning adds its tables before any changes, and creates the
    /// generation of each once none refuses.
    pub(crate) async fn planned_child(
        &self,
        root: usize,
        path: &[Arc<str>],
    ) -> Result<usize, Error> {
        let key = (root, path.to_vec());
        let _adding = self.adding.lock().await;
        if let Some(index) = self.children.lock().get(&key) {
            return Ok(*index);
        }
        let index = self.new_child(root, path)?;
        self.children.lock().insert(key, index);
        Ok(index)
    }

    /// Adds the child table at `path` below the table `root`, at its committed schema, if the
    /// stream may have another; returns its index.
    fn new_child(&self, root: usize, path: &[Arc<str>]) -> Result<usize, Error> {
        let parent = self.resolver(root);
        let root_view = self.view(root);
        let base = &root_view.table;
        let table_path = child_path(&base.path, path)
            .ok_or_else(|| Error::internal("a child table has no valid path"))?;
        let root_key = match (&root_view.table.merge, &root_view.meta.id) {
            (Some(key), Some(id)) => Some(RootKey {
                table: Arc::clone(&root_view.table.name),
                id: Arc::clone(id),
                seq: Arc::clone(&key.seq),
            }),
            _ => None,
        };
        let owner = owner(path).ok_or_else(|| Error::internal("a child table's path is empty"))?;
        let recorded = self.committed.get(&table_path);
        if recorded.is_none() {
            self.admit_another(root, &parent.stream)?;
        }
        let resolver = parent.child(root_key, owner);
        let model = Model::from_state(recorded, &parent.stream, &table_path)?;
        let table = TableRef {
            name: self.name(&table_path, &resolver.naming)?,
            path: table_path,
            version: SchemaVersion(model.version),
            generation: base.generation,
            merge: None,
        };
        self.add(resolver, &table, model)
    }

    /// Admits a child table state does not record below the table `root`, of `stream`, if the
    /// table has fewer than its limit; recorded ones are added first, so they count.
    fn admit_another(&self, root: usize, stream: &StreamName) -> Result<(), Error> {
        let below = self
            .children
            .lock()
            .range((root, Vec::new())..)
            .take_while(|((parent, _), _)| *parent == root)
            .count();
        let limit = self.children_limit;
        if below < limit {
            return Ok(());
        }
        Err(Error::schema(format!(
            "stream {stream}: a child table more would pass the limit of {limit}"
        ))
        .with_code(codes::CHILD_TABLES_EXCEEDED)
        .with_stream(stream))
    }

    /// Of `children`, the child tables below the table `root` that its stream's declared schema
    /// makes, those the stream takes as declared: all while the table is not yet created, and
    /// after that those state records.
    ///
    /// Once the table exists, a declared array new to it is a change to the stream's schema,
    /// which the policy of the array's column decides as it decides an undeclared one: a stream
    /// that evolves takes it, one that discards drops its rows as they arrive. An array no table
    /// can be named after is left to its rows, which its policy decides as they arrive.
    ///
    /// # Errors
    ///
    /// A new declared array of a stream whose schema is frozen is `schema_frozen`, a Schema
    /// error, before anything is read.
    pub(crate) fn declared_children(
        &self,
        root: usize,
        children: Vec<Child>,
    ) -> Result<Vec<Child>, Error> {
        let view = self.view(root);
        let resolver = self.resolver(root);
        let mut declared = Vec::with_capacity(children.len());
        for (path, incoming) in children {
            let Some(child) = child_path(&view.table.path, &path) else {
                continue;
            };
            let column = owner(&path).unwrap_or_else(|| ColumnPath::from(""));
            match resolver.settings.column(&column).policy {
                _ if !view.model.created() || self.committed.contains_key(&child) => {
                    declared.push((path, incoming));
                }
                SchemaPolicy::Evolve => declared.push((path, incoming)),
                SchemaPolicy::Freeze => {
                    let stream = &resolver.stream;
                    return Err(Error::schema(format!(
                        "stream {stream}: array {}: the declared schema gained an array, which \
                         would add a child table to a frozen schema",
                        path.join(".")
                    ))
                    .with_code(codes::SCHEMA_FROZEN)
                    .with_stream(stream));
                }
                SchemaPolicy::DiscardRow | SchemaPolicy::DiscardValue => {}
            }
        }
        Ok(declared)
    }

    /// What becomes of rows for the child table at `path` below `root`, which may be new.
    ///
    /// A child table that exists, which includes one the stream's declared schema made, or that
    /// state records takes its rows, as does a new one while the stream's table is being created:
    /// in a flush that `existed` says found it not yet created, as a table being created takes
    /// every column. After that, a new child table is a change to the stream's schema, which its
    /// policy for the array's column decides. So is an array no table can be named after,
    /// whenever it arrives: a stream that discards changes drops it, and any other is refused.
    pub(crate) fn admit_child(&self, root: usize, path: &[Arc<str>], existed: bool) -> Admission {
        let key = (root, path.to_vec());
        let base = self.view(root).table.path.clone();
        let child = child_path(&base, path);
        if let Some(child) = &child
            && (!existed
                || self.children.lock().contains_key(&key)
                || self.committed.contains_key(child))
        {
            return Admission::Add;
        }
        // A child table's settings are those of the stream's column whose arrays it holds.
        let column = owner(path).unwrap_or_else(|| ColumnPath::from(""));
        match self.resolver(root).settings.column(&column).policy {
            SchemaPolicy::Freeze => Admission::Refuse,
            SchemaPolicy::DiscardValue => Admission::Discard,
            SchemaPolicy::DiscardRow => Admission::DiscardParents,
            SchemaPolicy::Evolve if child.is_some() => Admission::Add,
            SchemaPolicy::Evolve => Admission::Unnamable,
        }
    }

    /// The paths below `root` of the child tables state records for it.
    pub(crate) fn recorded_children(&self, root: usize) -> Vec<Vec<Arc<str>>> {
        let base = self.view(root).table.path.clone();
        let depth = base.segments().count();
        self.recorded_below(&base)
            .map(|path| path.segments().skip(depth).map(Arc::from).collect())
            .collect()
    }

    /// Whether state records a child table below the table at `path`.
    pub(crate) fn records_children(&self, path: &TablePath) -> bool {
        self.recorded_below(path).next().is_some()
    }

    /// The paths of the tables state records below the table at `base`.
    fn recorded_below<'a>(&'a self, base: &'a TablePath) -> impl Iterator<Item = &'a TablePath> {
        let depth = base.segments().count();
        self.committed.keys().filter(move |path| {
            path.segments().count() > depth && path.segments().take(depth).eq(base.segments())
        })
    }

    /// Every child table of a merge stream, as commits list them: each follows its root.
    pub(crate) fn child_tables(&self) -> Vec<ChildTable> {
        let slots = self.slots.read().clone();
        slots
            .iter()
            .filter_map(|slot| {
                let view = slot.current.lock();
                let merge = view.table.merge.clone().filter(|key| key.root.is_some())?;
                Some(ChildTable {
                    table: Arc::clone(&view.table.name),
                    merge,
                })
            })
            .collect()
    }

    /// The paths of `root` and of every child table added below it.
    pub(crate) fn family(&self, root: usize) -> Vec<TablePath> {
        let mut paths = vec![self.view(root).table.path.clone()];
        let children: Vec<usize> = self
            .children
            .lock()
            .iter()
            .filter(|((parent, _), _)| *parent == root)
            .map(|(_, index)| *index)
            .collect();
        paths.extend(
            children
                .into_iter()
                .map(|index| self.view(index).table.path.clone()),
        );
        paths
    }
}

/// The path of the child table at `path` below the table at `base`, where a table can be named
/// after each of its levels.
fn child_path(base: &TablePath, path: &[Arc<str>]) -> Option<TablePath> {
    if !path.iter().all(|level| levels::nameable(level)) {
        return None;
    }
    TablePath::new(base.segments().chain(path.iter().map(AsRef::as_ref))).ok()
}

/// The stream's column a child table at `path` below its stream's table holds the arrays of,
/// whose settings it takes: the first key its first level names.
fn owner(path: &[Arc<str>]) -> Option<ColumnPath> {
    let first = path.first()?;
    let keys = levels::keys(first);
    keys.first().map(|key| ColumnPath::from(key.as_str()))
}
