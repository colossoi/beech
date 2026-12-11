use beech_core::{BeechError, Result, Scalar, Table, storage::Repository};
use beech_write::{BuildOptions, Change, FileWriter, WorkingTable};
use std::{collections::BTreeMap, sync::Arc};

struct WorkingIndex {
    columns: Vec<usize>,
    projection: Vec<usize>,
    tree: WorkingTable,
}

/// All trees for one SQLite transaction, finalized into the same FileWriter.
pub(super) struct WorkingTables {
    pub(super) base: WorkingTable,
    indexes: BTreeMap<String, WorkingIndex>,
    failed: bool,
}

impl WorkingTables {
    pub(super) fn new(table: &Table, repository: &Arc<Repository>) -> Result<Self> {
        let open = |tree| WorkingTable::new(tree, repository.clone(), BuildOptions::default());
        let mut base = table.clone();
        let mut indexes = BTreeMap::new();
        for (name, index) in table.indexes() {
            let (projection, _) = table.schema().index_layout(index.columns())?;
            indexes.insert(
                name.clone(),
                WorkingIndex {
                    columns: index.columns().into(),
                    projection,
                    tree: open(table.index_table(name)?)?,
                },
            );
            base = base.without_index(name)?;
        }
        Ok(Self {
            base: open(base)?,
            indexes,
            failed: false,
        })
    }

    fn check(&self) -> Result<()> {
        if self.failed {
            return Err(BeechError::Query(
                "working tree edit failed; roll back the transaction".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn tree(&mut self, name: Option<&str>) -> Result<&mut WorkingTable> {
        self.check()?;
        match name {
            None => Ok(&mut self.base),
            Some(name) => self
                .indexes
                .get_mut(name)
                .map(|i| &mut i.tree)
                .ok_or_else(|| BeechError::Query(format!("unknown index {name:?}"))),
        }
    }

    pub(super) fn apply(&mut self, change: Change) -> Result<()> {
        self.check()?;
        let old = if self.indexes.is_empty() || matches!(change, Change::Insert { .. }) {
            None
        } else {
            self.base.row_by_key(change.key())?
        };
        // A scratch I/O failure between edits must prevent publishing any of the trees.
        self.failed = true;
        for index in self.indexes.values_mut() {
            let project = |record: &[Scalar]| -> Vec<_> {
                index.projection.iter().map(|&i| record[i].clone()).collect()
            };
            let previous = old.as_ref().map(|(id, record)| (*id, project(record)));
            let next = match &change {
                Change::Delete { .. } => None,
                Change::Insert { record, row_id, .. } | Change::Update { record, row_id, .. } => {
                    Some((*row_id, project(record)))
                }
            };
            if previous == next {
                continue;
            }
            if let Some((_, key)) = previous {
                index.tree.apply(Change::Delete { key })?;
            }
            if let Some((row_id, key)) = next {
                index.tree.apply(Change::Insert {
                    record: key.clone(),
                    key,
                    row_id,
                })?;
            }
        }
        self.base.apply(change)?;
        self.failed = false;
        Ok(())
    }

    pub(super) fn finish(&mut self, writer: &mut FileWriter) -> Result<Table> {
        self.check()?;
        let mut table = self.base.finish(writer)?;
        for (name, index) in &mut self.indexes {
            let tree = index.tree.finish(writer)?;
            table = table.with_index(name.clone(), index.columns.clone(), tree.root().cloned())?;
        }
        Ok(table)
    }
}
