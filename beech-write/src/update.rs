use crate::tree::{shape, Shaping};
use crate::{
    batch_from_rows,
    transaction::{read_frame, records, write_frame, RowRecord},
    BuildOptions, ObjectSink, Transaction, TransactionStats,
};
use beech_core::{
    codec::{
        self,
        thrift::{decode_key, encode_key},
    },
    query::{KeyRange, RowCursor},
    BeechError, Id, InternalNode, Key, KeyOrdering, NodeRef, NodeSource, Result, Row, Scalar, Table,
};
use beech_disk::{ExternalSort, PageStore, SortLimits, Spool, Workspace};
use std::{
    cmp::Ordering,
    io::{self, BufRead, Write},
    ops::Bound,
    sync::Arc,
};

#[derive(Debug, Clone)]
pub enum Change {
    Insert {
        key: Key,
        row_id: i64,
        record: Vec<Scalar>,
    },
    Update {
        key: Key,
        row_id: i64,
        record: Vec<Scalar>,
    },
    Delete {
        key: Key,
    },
}

struct OrderedChange {
    sequence: u64,
    change: Change,
}

type ChangeOrder = fn(&OrderedChange, &OrderedChange) -> Ordering;

/// Disk-backed mutations ordered by key at consumption time. Sequence numbers
/// retain submission order for repeated operations on the same key.
pub struct MutationBatch {
    sort: Option<ExternalSort<OrderedChange, ChangeOrder>>,
    next_sequence: u64,
}

impl MutationBatch {
    pub fn new(limits: SortLimits) -> Result<Self> {
        let workspace = Workspace::new()?;
        let compare: ChangeOrder = |left, right| {
            left.change
                .key()
                .compare_key(right.change.key())
                .expect("validated mutation keys")
                .then_with(|| left.sequence.cmp(&right.sequence))
        };
        Ok(Self {
            sort: Some(ExternalSort::new(
                &workspace,
                limits,
                compare,
                write_ordered_change,
                read_ordered_change,
                |change| change.change.memory_size() + std::mem::size_of::<u64>(),
            )),
            next_sequence: 0,
        })
    }

    pub fn push(&mut self, change: Change) -> Result<()> {
        let sequence = self.next_sequence;
        self.next_sequence = sequence
            .checked_add(1)
            .ok_or_else(|| BeechError::Query("mutation sequence overflow".into()))?;
        self.sort
            .as_mut()
            .ok_or_else(|| BeechError::Query("mutation batch already consumed".into()))?
            .push(OrderedChange { sequence, change })?;
        Ok(())
    }

    pub fn apply(mut self, working: &mut WorkingTable) -> Result<()> {
        let mut sorted = self
            .sort
            .take()
            .ok_or_else(|| BeechError::Query("mutation batch already consumed".into()))?
            .finish()?;
        for change in sorted.reader()? {
            working.apply(change?.change)?;
        }
        Ok(())
    }
}

fn write_ordered_change(change: &OrderedChange, writer: &mut dyn Write) -> io::Result<()> {
    writer.write_all(&change.sequence.to_le_bytes())?;
    change.change.write(writer)
}

fn read_ordered_change(reader: &mut dyn BufRead) -> io::Result<Option<OrderedChange>> {
    let mut sequence = [0; 8];
    match reader.read(&mut sequence[..1])? {
        0 => return Ok(None),
        1 => reader.read_exact(&mut sequence[1..])?,
        _ => unreachable!("one-byte read returned more than one byte"),
    }
    let change = Change::read(reader)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "missing mutation"))?;
    Ok(Some(OrderedChange {
        sequence: u64::from_le_bytes(sequence),
        change,
    }))
}
impl Change {
    pub fn key(&self) -> &Key {
        match self {
            Self::Insert { key, .. } | Self::Update { key, .. } | Self::Delete { key } => key,
        }
    }
}

/// Spool mutations and apply them in submission order to a private working tree.
/// Repeated keys see earlier edits. Abort publication on error; finalization may
/// already have staged objects.
pub fn apply_changes(
    changes: impl IntoIterator<Item = Change>,
    table: &Table,
    source: &impl NodeSource,
    sink: &mut impl ObjectSink,
    options: BuildOptions,
) -> Result<Table> {
    let mut transaction = Transaction::new(table.schema().clone(), SortLimits::default())?;
    for change in changes {
        transaction.push(change)?;
    }
    transaction.apply(table, source, sink, options)
}
// Temporary identities are private to this processor; only final content IDs
// leave it. References carry the same routing metadata for either location.
#[derive(Clone)]
enum Location {
    Stored(Id),
    Working(u64),
}
#[derive(Clone)]
pub(crate) struct Reference {
    location: Location,
    height: u32,
    count: u64,
    key: Key,
}
impl Reference {
    fn stored(node: &NodeRef) -> Self {
        Self {
            location: Location::Stored(node.id()),
            height: node.height(),
            count: node.row_count(),
            key: node.max_key().clone(),
        }
    }
    fn node(&self, table: &Table) -> Result<NodeRef> {
        let Location::Stored(id) = self.location else {
            return Err(BeechError::InvalidNode(
                "temporary reference cannot be published".into(),
            ));
        };
        NodeRef::new(table.schema(), id, self.height, self.count, self.key.clone())
    }
    fn write(&self, writer: &mut dyn Write) -> io::Result<()> {
        let location = match self.location {
            Location::Stored(id) => Scalar::Binary(id.as_bytes().to_vec()),
            Location::Working(id) => Scalar::UInt64(id),
        };
        let mut values = vec![
            location,
            Scalar::UInt64(self.height.into()),
            Scalar::UInt64(self.count),
        ];
        values.extend(self.key.iter().cloned());
        write_frame(writer, &encode_key(&values).map_err(io::Error::other)?)
    }
    fn read(reader: &mut dyn BufRead) -> io::Result<Option<Self>> {
        let Some(bytes) = read_frame(reader)? else {
            return Ok(None);
        };
        let mut values = decode_key(&bytes).map_err(io::Error::other)?.into_iter();
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid working reference");
        let location = match values.next() {
            Some(Scalar::Binary(id)) => Location::Stored(Id::from_slice(&id).map_err(io::Error::other)?),
            Some(Scalar::UInt64(id)) => Location::Working(id),
            _ => return Err(invalid()),
        };
        let (Some(Scalar::UInt64(height)), Some(Scalar::UInt64(count))) = (values.next(), values.next())
        else {
            return Err(invalid());
        };
        Ok(Some(Self {
            location,
            height: height.try_into().map_err(|_| invalid())?,
            count,
            key: values.collect(),
        }))
    }
}

// Private working nodes; scratch encoding is independent of final object formats.
pub(crate) enum WorkingNode {
    Leaf(Vec<Row>),
    Branch(Vec<Reference>),
}
impl WorkingNode {
    #[cfg(test)]
    pub(crate) fn pages(workspace: &beech_disk::Workspace) -> io::Result<PageStore<Self>> {
        Self::pages_with_budget(workspace, 8 * 1024 * 1024)
    }
    pub(crate) fn pages_with_budget(
        workspace: &beech_disk::Workspace,
        budget: usize,
    ) -> io::Result<PageStore<Self>> {
        Ok(PageStore::new(workspace, Self::write, Self::read)?.with_cache(budget, Self::decoded_size))
    }
    fn decoded_size(&self) -> usize {
        fn key_bytes(key: &Vec<Scalar>) -> usize {
            key.capacity() * std::mem::size_of::<Scalar>()
                + key
                    .iter()
                    .map(|v| match v {
                        Scalar::Utf8(v) => v.capacity(),
                        Scalar::Binary(v) => v.capacity(),
                        _ => 0,
                    })
                    .sum::<usize>()
        }
        std::mem::size_of::<Self>()
            + match self {
                Self::Leaf(rows) => {
                    rows.capacity() * std::mem::size_of::<Row>()
                        + rows.iter().map(|(_, row)| key_bytes(row)).sum::<usize>()
                }
                Self::Branch(children) => {
                    children.capacity() * std::mem::size_of::<Reference>()
                        + children.iter().map(|r| key_bytes(&r.key)).sum::<usize>()
                }
            }
    }
    fn write(&self, writer: &mut dyn Write) -> io::Result<()> {
        match self {
            Self::Leaf(rows) => {
                writer.write_all(&[0])?;
                for row in rows {
                    RowRecord(row.clone()).write(writer)?;
                }
            }
            Self::Branch(children) => {
                writer.write_all(&[1])?;
                for child in children {
                    child.write(writer)?;
                }
            }
        }
        Ok(())
    }
    fn read(reader: &mut dyn BufRead) -> io::Result<Self> {
        let mut tag = [0];
        reader.read_exact(&mut tag)?;
        match tag[0] {
            0 => Ok(Self::Leaf(
                records(reader, RowRecord::read).map(|r| r.map(|r| r.0)).collect::<io::Result<_>>()?,
            )),
            1 => Ok(Self::Branch(
                records(reader, Reference::read).collect::<io::Result<_>>()?,
            )),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "invalid working node")),
        }
    }
}

/// A queryable, private table view backed by a decoded LRU and temporary key-value store
/// used for incremental updates. Mutations are visible to scans immediately;
/// dropping the value rolls them back.
pub struct WorkingTable {
    tree: WorkingTree<std::sync::Arc<dyn NodeSource>>,
    root: Option<Reference>,
    max_row_id: i64,
    revision: u64,
}

/// Cursor state for an ordered scan of a [`WorkingTable`].
/// After an edit, resume in the current tree strictly after the last returned key.
/// Changes ahead of that key are visible; an exhausted scan stays exhausted.
pub struct WorkingScan {
    pending: Vec<Reference>,
    rows: std::vec::IntoIter<Row>,
    last_key: Option<Key>,
    revision: u64,
    exhausted: bool,
    range: KeyRange,
}

impl WorkingTable {
    pub fn new(
        table: Table,
        source: std::sync::Arc<dyn NodeSource>,
        options: BuildOptions,
    ) -> Result<Self> {
        Self::with_decoded_budget(table, source, options, 8 * 1024 * 1024)
    }
    /// Budget retained decoded allocations; zero disables caching. Oversized nodes spill directly.
    pub fn with_decoded_budget(
        table: Table,
        source: std::sync::Arc<dyn NodeSource>,
        options: BuildOptions,
        budget: usize,
    ) -> Result<Self> {
        if !table.indexes().is_empty() {
            return Err(BeechError::Query(
                "row edits on tables with secondary indexes are not supported yet".into(),
            ));
        }
        let workspace = beech_disk::Workspace::new()?;
        let root = table.root().map(Reference::stored);
        let max_row_id = table.max_row_id();
        Ok(Self {
            tree: WorkingTree {
                pages: WorkingNode::pages_with_budget(&workspace, budget)?,
                workspace,
                table,
                source,
                options,
                next_id: 0,
                stats: TransactionStats::default(),
            },
            root,
            max_row_id,
            revision: 0,
        })
    }

    pub fn table(&self) -> &Table {
        &self.tree.table
    }

    pub fn next_row_id(&self) -> Result<i64> {
        self.max_row_id.checked_add(1).ok_or_else(|| BeechError::Query("rowid space exhausted".into()))
    }

    pub fn page_stats(&self) -> beech_disk::PageStats {
        self.tree.pages.stats()
    }

    pub fn apply(&mut self, change: Change) -> Result<()> {
        let revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| BeechError::Query("working table revision overflow".into()))?;
        self.tree.stats.operations += 1;
        if let Change::Insert { row_id, .. } | Change::Update { row_id, .. } = &change {
            self.max_row_id = self.max_row_id.max(*row_id);
        }
        self.root = self.tree.edit(self.root.as_ref(), change)?;
        self.revision = revision;
        Ok(())
    }

    pub fn scan(&self) -> WorkingScan {
        WorkingScan {
            pending: self.root.clone().into_iter().collect(),
            rows: Vec::new().into_iter(),
            last_key: None,
            revision: self.revision,
            exhausted: false,
            range: KeyRange::default(),
        }
    }

    /// Seek to the first leaf that can contain the lower bound.
    pub fn scan_range(&mut self, range: KeyRange) -> Result<WorkingScan> {
        range.validate(self.table().schema())?;
        let mut scan = self.scan();
        if let Some(root) = &self.root {
            if let Bound::Included(key) | Bound::Excluded(key) = &range.lower {
                scan.pending = self.tree.cursor(root, key)?.remaining();
            }
        }
        scan.range = range;
        Ok(scan)
    }

    pub fn next_row(&mut self, scan: &mut WorkingScan) -> Result<Option<Row>> {
        if scan.exhausted {
            return Ok(None);
        }
        if scan.revision != self.revision {
            scan.pending.clear();
            scan.rows = Vec::new().into_iter();
            if let Some(root) = &self.root {
                if let Some(key) = &scan.last_key {
                    scan.pending = self.tree.cursor(root, key)?.remaining();
                } else {
                    scan.pending.push(root.clone());
                }
            }
            scan.revision = self.revision;
        }
        loop {
            if let Some(row) = scan.rows.next() {
                let key = self.tree.table.schema().key_from_row(&row)?;
                match scan.range.compare_key(&key)? {
                    Ordering::Less => continue,
                    Ordering::Greater => {
                        scan.exhausted = true;
                        return Ok(None);
                    }
                    Ordering::Equal => (),
                }
                if let Some(previous) = &scan.last_key {
                    if key.compare_key(previous)? != Ordering::Greater {
                        continue;
                    }
                }
                scan.last_key = Some(key);
                return Ok(Some(row));
            }
            let Some(reference) = scan.pending.pop() else {
                scan.exhausted = true;
                return Ok(None);
            };
            if reference.height == 0 {
                scan.rows = self.tree.rows(Some(&reference))?.into_iter();
            } else {
                let mut children = self.tree.children(&reference)?;
                children.reverse();
                scan.pending.extend(children);
            }
        }
    }

    pub fn row_by_id(&mut self, row_id: i64) -> Result<Option<Row>> {
        let mut scan = self.scan();
        while let Some(row) = self.next_row(&mut scan)? {
            if row.0 == row_id {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    pub fn row_by_key(&mut self, key: &[Scalar]) -> Result<Option<Row>> {
        let key = key.to_vec();
        self.table().schema().validate_key(&key, false)?;
        let mut scan = self.scan_range(KeyRange::prefix(key))?;
        self.next_row(&mut scan)
    }

    pub fn finish(&mut self, sink: &mut impl ObjectSink) -> Result<Table> {
        let root = self.root.as_ref().map(|root| self.tree.finalize(root, sink)).transpose()?;
        self.tree.table.clone().with_max_row_id(self.max_row_id).with_root(root)
    }
}

pub(crate) fn apply_ordered(
    changes: impl Iterator<Item = io::Result<Change>>,
    pages: PageStore<WorkingNode>,
    workspace: Workspace,
    table: &Table,
    input_bytes: u64,
    source: &impl NodeSource,
    sink: &mut impl ObjectSink,
    options: BuildOptions,
) -> Result<(Table, TransactionStats)> {
    let started = std::time::Instant::now();

    let mut tree = WorkingTree {
        pages,
        workspace,
        table: table.clone(),
        source: BorrowedSource(source),
        options,
        next_id: 0,
        stats: TransactionStats {
            input_bytes,
            peak_scratch_bytes: input_bytes,
            ..Default::default()
        },
    };
    let mut root = table.root().map(Reference::stored);
    for change in changes {
        tree.stats.operations += 1;
        root = tree.edit(root.as_ref(), change?)?;
    }
    let root = root.as_ref().map(|r| tree.finalize(r, sink)).transpose()?;
    let pages = tree.pages.stats();
    tree.stats.peak_scratch_bytes = input_bytes + pages.peak_disk_bytes;
    tree.stats.scratch_bytes_written = pages.bytes_written;
    tree.stats.peak_decoded_bytes = pages.peak_cached_bytes;
    tree.stats.decoded_cache_hits = pages.cache_hits;
    tree.stats.decoded_cache_misses = pages.cache_misses;
    tree.stats.dirty_evictions = pages.dirty_evictions;
    tree.stats.final_height = root.as_ref().map(NodeRef::height);
    tree.stats.elapsed = started.elapsed();
    Ok((table.with_root(root)?, tree.stats))
}

struct BorrowedSource<'a>(&'a dyn NodeSource);
impl NodeSource for BorrowedSource<'_> {
    fn get_internal(
        &self,
        reference: &NodeRef,
        schema: &beech_core::TableSchema,
    ) -> Result<std::sync::Arc<InternalNode>> {
        self.0.get_internal(reference, schema)
    }

    fn open_leaf(
        &self,
        reference: &NodeRef,
        schema: &beech_core::TableSchema,
    ) -> Result<beech_core::storage::Leaf> {
        self.0.open_leaf(reference, schema)
    }
}

struct WorkingTree<S> {
    pages: PageStore<WorkingNode>,
    workspace: Workspace,
    table: Table,
    source: S,
    options: BuildOptions,
    next_id: u64,
    stats: TransactionStats,
}

// A cursor over nodes at one height, including neighbors across parent boundaries.
#[derive(Clone)]
struct CursorFrame {
    reference: Reference,
    children: Arc<[Reference]>,
    index: usize,
}
struct LevelCursor {
    reference: Reference,
    children: Option<Arc<[Reference]>>,
    ancestors: Vec<CursorFrame>,
}
impl LevelCursor {
    fn remaining(self) -> Vec<Reference> {
        let mut pending = Vec::new();
        for frame in self.ancestors {
            pending.extend(frame.children[frame.index + 1..].iter().rev().cloned());
        }
        pending.push(self.reference);
        pending
    }

    fn parent(&self) -> Option<Self> {
        let mut ancestors = self.ancestors.clone();
        let frame = ancestors.pop()?;
        Some(Self {
            reference: frame.reference,
            children: Some(frame.children),
            ancestors,
        })
    }
}

// Keep single replacements free of spool I/O. A second replacement switches to disk,
// so repairing an arbitrarily long suffix does not retain all its references.
enum Replacements {
    Single(Option<Reference>),
    Spilled(Spool),
}
impl Replacements {
    fn new() -> Self {
        Self::Single(None)
    }
    fn single(&self) -> Option<&Reference> {
        match self {
            Self::Single(reference) => reference.as_ref(),
            Self::Spilled(_) => None,
        }
    }
    fn len(&self) -> u64 {
        match self {
            Self::Single(reference) => u64::from(reference.is_some()),
            Self::Spilled(spool) => spool.len(),
        }
    }
    fn push(&mut self, reference: Reference, workspace: &Workspace) -> io::Result<()> {
        match self {
            Self::Single(None) => *self = Self::Single(Some(reference)),
            Self::Single(Some(first)) => {
                let mut spool = Spool::new(workspace)?;
                spool.append(|out| first.write(out))?;
                spool.append(|out| reference.write(out))?;
                *self = Self::Spilled(spool);
            }
            Self::Spilled(spool) => spool.append(|out| reference.write(out))?,
        }
        Ok(())
    }
    fn iter(&mut self) -> io::Result<Box<dyn Iterator<Item = io::Result<Reference>> + '_>> {
        Ok(match self {
            Self::Single(reference) => Box::new(reference.clone().into_iter().map(Ok)),
            Self::Spilled(spool) => Box::new(records(spool.reader()?, Reference::read)),
        })
    }
}

// Inclusive range of old nodes replaced by a sequence of newly shaped nodes.
struct Splice {
    first: Key,
    last: Key,
    nodes: Replacements,
}

impl<S: NodeSource> WorkingTree<S> {
    fn remove(&mut self, reference: &Reference) -> Result<()> {
        if let Location::Working(id) = reference.location {
            self.pages.remove(id)?;
        }
        Ok(())
    }
    fn write_node(&mut self, id: u64, node: WorkingNode, leaf: bool) -> Result<()> {
        self.pages.write(id, node)?;
        if leaf {
            self.stats.leaf_writes += 1;
        } else {
            self.stats.branch_writes += 1;
        }
        Ok(())
    }
    fn reuse(reference: Option<&Reference>) -> Option<u64> {
        reference.and_then(|r| match r.location {
            Location::Working(id) => Some(id),
            _ => None,
        })
    }
    fn allocate(&mut self, reuse: &mut Option<u64>) -> Result<u64> {
        if let Some(id) = reuse.take() {
            return Ok(id);
        }
        let id = self.next_id;
        self.next_id =
            id.checked_add(1).ok_or_else(|| BeechError::InvalidNode("temporary ID overflow".into()))?;
        Ok(id)
    }
    fn rows(&mut self, reference: Option<&Reference>) -> Result<Vec<Row>> {
        let Some(reference) = reference else {
            return Ok(vec![]);
        };
        match reference.location {
            Location::Stored(_) => {
                let table = self.table.with_root(Some(reference.node(&self.table)?))?;
                let result = RowCursor::new(&self.source, &table, vec![])?.collect();

                result
            }
            Location::Working(id) => Ok(self.pages.read(id, |node| match node {
                WorkingNode::Leaf(rows) => Ok(rows.clone()),
                _ => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected working leaf",
                )),
            })?),
        }
    }
    fn children(&mut self, reference: &Reference) -> Result<Vec<Reference>> {
        match reference.location {
            Location::Stored(_) => {
                let children = self
                    .source
                    .get_internal(&reference.node(&self.table)?, self.table.schema())?
                    .children()
                    .iter()
                    .map(Reference::stored)
                    .collect();

                Ok(children)
            }
            Location::Working(id) => Ok(self.pages.read(id, |node| match node {
                WorkingNode::Branch(children) => Ok(children.clone()),
                _ => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected working branch",
                )),
            })?),
        }
    }
    fn cursor(&mut self, root: &Reference, key: &Key) -> Result<LevelCursor> {
        let mut cursor = LevelCursor {
            reference: root.clone(),
            children: None,
            ancestors: vec![],
        };
        while cursor.reference.height > 0 {
            self.stats.branch_visits += 1;
            let children: Arc<[Reference]> = self.children(&cursor.reference)?.into();
            let mut index = children.len() - 1;
            for (i, child) in children.iter().enumerate() {
                if child.key.compare_key(key)? != Ordering::Less {
                    index = i;
                    break;
                }
            }
            let reference = std::mem::replace(&mut cursor.reference, children[index].clone());
            cursor.ancestors.push(CursorFrame {
                reference,
                children,
                index,
            });
        }
        Ok(cursor)
    }
    fn move_cursor(&mut self, cursor: &mut LevelCursor, forward: bool) -> Result<bool> {
        let Some(depth) = cursor.ancestors.iter().rposition(|frame| {
            if forward {
                frame.index + 1 < frame.children.len()
            } else {
                frame.index > 0
            }
        }) else {
            return Ok(false);
        };
        let height = cursor.reference.height;
        cursor.ancestors.truncate(depth + 1);
        let frame = &mut cursor.ancestors[depth];
        frame.index = if forward { frame.index + 1 } else { frame.index - 1 };
        cursor.reference = frame.children[frame.index].clone();
        cursor.children = None;
        while cursor.reference.height > height {
            self.stats.branch_visits += 1;
            let children: Arc<[Reference]> = self.children(&cursor.reference)?.into();
            let index = if forward { 0 } else { children.len() - 1 };
            let reference = std::mem::replace(&mut cursor.reference, children[index].clone());
            cursor.ancestors.push(CursorFrame {
                reference,
                children,
                index,
            });
        }
        Ok(true)
    }
    fn edit(&mut self, root: Option<&Reference>, change: Change) -> Result<Option<Reference>> {
        let cursor = root.map(|r| self.cursor(r, change.key())).transpose()?;
        let reference = cursor.as_ref().map(|c| &c.reference);
        self.stats.leaf_visits += u64::from(reference.is_some());
        let mut rows = self.rows(reference)?;
        let mut index = rows.len();
        let mut found = false;
        for (i, row) in rows.iter().enumerate() {
            let order = self.table.schema().key_from_row(row)?.compare_key(change.key())?;
            if order != Ordering::Less {
                index = i;
                found = order == Ordering::Equal;
                break;
            }
        }
        match change {
            Change::Insert { key, row_id, record } => {
                if found {
                    return Err(BeechError::Query(format!("duplicate key: {key:?}")));
                }
                rows.insert(index, (row_id, record));
            }
            Change::Update { key, row_id, record } => {
                if !found {
                    return Err(BeechError::Query(format!("key not found: {key:?}")));
                }
                let row = (row_id, record);
                if rows[index] == row {
                    self.stats.no_op_updates += 1;
                    return Ok(root.cloned());
                }
                rows[index] = row;
            }
            Change::Delete { key } => {
                if !found {
                    return Err(BeechError::Query(format!("key not found: {key:?}")));
                }
                rows.remove(index);
            }
        }
        let (mut splice, mut parent) = self.repair_leaves(cursor, rows)?;
        while let Some(cursor) = parent {
            (splice, parent) = self.repair_branches(cursor, splice)?;
        }
        let mut level = splice.nodes;
        while level.len() > 1 {
            level = self.branches(level)?;
        }
        let mut root = level.single().cloned();
        while let Some(reference) = &root {
            if reference.height == 0 {
                break;
            }
            self.stats.branch_visits += 1;
            let mut children = self.children(reference)?;
            if children.len() != 1 {
                break;
            }
            self.remove(reference)?;
            self.stats.root_collapses += 1;
            root = children.pop();
        }
        Ok(root)
    }
    fn leaf(&mut self, rows: Vec<Row>, reuse: &mut Option<u64>) -> Result<Reference> {
        let key = self.table.schema().key_from_row(rows.last().unwrap())?;
        let count = rows.len() as u64;
        let id = self.allocate(reuse)?;
        self.write_node(id, WorkingNode::Leaf(rows), true)?;
        Ok(Reference {
            location: Location::Working(id),
            height: 0,
            count,
            key,
        })
    }
    fn repair_leaves(
        &mut self,
        mut cursor: Option<LevelCursor>,
        mut rows: Vec<Row>,
    ) -> Result<(Splice, Option<LevelCursor>)> {
        let parent = cursor.as_ref().and_then(LevelCursor::parent);
        let first = match &cursor {
            Some(cursor) => cursor.reference.key.clone(),
            None => self.table.schema().key_from_row(rows.last().unwrap())?,
        };
        let mut last = first.clone();
        let original = Self::reuse(cursor.as_ref().map(|c| &c.reference));
        let mut reuse = original;
        let mut nodes = Replacements::new();
        let mut shaping = Shaping::new(self.options, 1);
        let mut consumed = 0;
        loop {
            for row in rows {
                let bytes = codec::thrift::encode_row_for_splitting(&row)?;
                if let Some(group) = shaping.push(row, &bytes) {
                    nodes.push(self.leaf(group, &mut reuse)?, &self.workspace)?;
                }
            }
            let Some(cursor) = &mut cursor else { break };
            consumed += 1;
            last = cursor.reference.key.clone();
            if Self::reuse(Some(&cursor.reference)) != original {
                self.remove(&cursor.reference)?;
            }
            // A cut at an old node boundary resets the shaper to the exact state
            // used by the untouched suffix. A partial final leaf is also valid.
            if shaping.at_boundary() || !self.move_cursor(cursor, true)? {
                break;
            }
            self.stats.leaf_visits += 1;
            rows = self.rows(Some(&cursor.reference))?;
        }
        for group in shaping.finish() {
            nodes.push(self.leaf(group, &mut reuse)?, &self.workspace)?;
        }
        if let Some(unused) = reuse {
            self.pages.remove(unused)?;
        }
        self.stats.leaf_splits += nodes.len().saturating_sub(consumed.max(1));
        Ok((Splice { first, last, nodes }, parent))
    }
    fn repair_branches(
        &mut self,
        mut cursor: LevelCursor,
        mut splice: Splice,
    ) -> Result<(Splice, Option<LevelCursor>)> {
        // If deleting a suffix leaves one child, it belongs in the preceding
        // branch. Include that branch before shaping so EOF matches a bulk build.
        if splice.first != splice.last || !splice.nodes.single().is_some_and(|r| r.key == splice.first) {
            self.move_cursor(&mut cursor, false)?;
        }
        let parent = cursor.parent();
        let first = cursor.reference.key.clone();
        let mut replacement = Some(splice.nodes.iter()?);
        let mut complete = false;
        let original = Self::reuse(Some(&cursor.reference));
        let mut reuse = original;
        let mut shaping = Shaping::new(self.options, 2);
        let mut nodes = Replacements::new();
        let mut consumed = 0;
        let last = loop {
            let children = match cursor.children.take() {
                Some(children) => children,
                None => {
                    self.stats.branch_visits += 1;
                    self.children(&cursor.reference)?.into()
                }
            };
            for child in children.iter().cloned() {
                if child.key == splice.first {
                    for new_child in replacement.take().expect("splice starts once") {
                        let new_child = new_child?;
                        let bytes = encode_key(&new_child.key)?;
                        if let Some(group) = shaping.push(new_child, &bytes) {
                            nodes.push(self.branch(group, &mut reuse)?, &self.workspace)?;
                        }
                    }
                }
                if replacement.is_none() && !complete {
                    complete = child.key == splice.last;
                } else {
                    let bytes = encode_key(&child.key)?;
                    if let Some(group) = shaping.push(child, &bytes) {
                        nodes.push(self.branch(group, &mut reuse)?, &self.workspace)?;
                    }
                }
            }
            consumed += 1;
            let last = cursor.reference.key.clone();
            if Self::reuse(Some(&cursor.reference)) != original {
                self.remove(&cursor.reference)?;
            }
            if (complete && shaping.at_boundary()) || !self.move_cursor(&mut cursor, true)? {
                break last;
            }
        };
        assert!(complete, "replacement range must exist in the parent level");
        for group in shaping.finish() {
            nodes.push(self.branch(group, &mut reuse)?, &self.workspace)?;
        }
        if let Some(unused) = reuse {
            self.pages.remove(unused)?;
        }
        self.stats.branch_splits += nodes.len().saturating_sub(consumed);
        Ok((Splice { first, last, nodes }, parent))
    }
    fn branch(&mut self, children: Vec<Reference>, reuse: &mut Option<u64>) -> Result<Reference> {
        let height = children[0]
            .height
            .checked_add(1)
            .ok_or_else(|| BeechError::InvalidNode("tree height overflow".into()))?;
        let count = children
            .iter()
            .try_fold(0u64, |n, r| n.checked_add(r.count))
            .ok_or_else(|| BeechError::InvalidNode("row count overflow".into()))?;
        let key = children.last().unwrap().key.clone();
        let id = self.allocate(reuse)?;
        self.write_node(id, WorkingNode::Branch(children), false)?;
        Ok(Reference {
            location: Location::Working(id),
            height,
            count,
            key,
        })
    }
    fn branches(&mut self, mut children: Replacements) -> Result<Replacements> {
        let mut output = Replacements::new();
        let mut reuse = None;

        shape(
            children.iter()?.map(|r| Ok(r?)),
            self.options,
            2,
            |r| encode_key(&r.key),
            |children| {
                output.push(self.branch(children, &mut reuse)?, &self.workspace)?;
                Ok(())
            },
        )?;
        Ok(output)
    }
    fn finalize(&mut self, reference: &Reference, sink: &mut impl ObjectSink) -> Result<NodeRef> {
        if let Location::Stored(_) = reference.location {
            return reference.node(&self.table);
        }
        let node = if reference.height == 0 {
            let schema = self.table.schema().clone();
            let rows = self.rows(Some(reference))?;
            codec::parquet::encode_leaf(&schema, &batch_from_rows(&schema, &rows)?)?
        } else {
            let children = self
                .children(reference)?
                .iter()
                .map(|r| self.finalize(r, sink))
                .collect::<Result<Vec<_>>>()?;
            codec::thrift::encode_internal(
                &InternalNode::new(self.table.schema(), reference.height, children)?,
                self.table.schema(),
            )?
        };
        sink.put(node.reference().id(), node.bytes())?;
        self.stats.staged_bytes += node.bytes().len() as u64;
        if reference.height == 0 {
            self.stats.leaves_staged += 1;
        } else {
            self.stats.branches_staged += 1;
        }
        Ok(node.reference().clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use beech_core::{
        storage::{FileStore, Repository},
        DataType, Field, TableSchema,
    };
    use beech_disk::Workspace;

    #[test]
    fn working_table_scans_disk_backed_mutations_in_key_order() {
        let workspace = Workspace::new().unwrap();
        let schema = TableSchema::new(vec![Field::new("k", DataType::Int64, false)], vec![0]).unwrap();
        let table = Table::new("t", schema, None, -1).unwrap();
        let source = std::sync::Arc::new(Repository::new(FileStore::new(workspace.path())));
        let mut working = WorkingTable::new(table, source, BuildOptions::new(64, 8).unwrap()).unwrap();
        for value in (0..100).rev() {
            working
                .apply(Change::Insert {
                    key: vec![Scalar::Int64(value)],
                    row_id: value,
                    record: vec![Scalar::Int64(value)],
                })
                .unwrap();
        }
        working
            .apply(Change::Update {
                key: vec![Scalar::Int64(50)],
                row_id: 500,
                record: vec![Scalar::Int64(50)],
            })
            .unwrap();
        working
            .apply(Change::Delete {
                key: vec![Scalar::Int64(25)],
            })
            .unwrap();
        assert_eq!(
            working.row_by_id(500).unwrap().unwrap().1,
            vec![Scalar::Int64(50)]
        );
        assert!(working.row_by_id(25).unwrap().is_none());
        let mut scan = working.scan();
        let mut rows = Vec::new();
        while let Some(row) = working.next_row(&mut scan).unwrap() {
            rows.push(row);
        }
        assert_eq!(rows.len(), 99);
        assert!(rows.windows(2).all(|rows| rows[0].1[0].compare(&rows[1].1[0]).unwrap().is_lt()));
        assert!(working.page_stats().cached_bytes > 0);
        assert_eq!(working.page_stats().bytes_written, 0);
    }

    #[test]
    fn repeated_edits_reuse_the_same_temporary_id() {
        let workspace = Workspace::new().unwrap();
        let schema = TableSchema::new(vec![Field::new("k", DataType::Int64, false)], vec![0]).unwrap();
        let table = Table::new("t", schema, None, 100).unwrap();
        let source = std::sync::Arc::new(Repository::new(FileStore::new(workspace.path())));
        let mut tree = WorkingTree {
            pages: WorkingNode::pages(&workspace).unwrap(),
            workspace: workspace.clone(),
            table,
            source,
            options: BuildOptions::new(100_000, 1).unwrap(),
            next_id: 0,
            stats: TransactionStats::default(),
        };
        let key = vec![Scalar::Int64(1)];
        let mut root = tree
            .edit(
                None,
                Change::Insert {
                    key: key.clone(),
                    row_id: 0,
                    record: key.clone(),
                },
            )
            .unwrap();
        for id in 1..100 {
            root = tree
                .edit(
                    root.as_ref(),
                    Change::Update {
                        key: key.clone(),
                        row_id: id,
                        record: key.clone(),
                    },
                )
                .unwrap();
            assert_eq!(tree.rows(root.as_ref()).unwrap(), vec![(id, key.clone())]);
            assert_eq!(tree.stats.leaf_writes, id as u64 + 1);
            assert_eq!(tree.stats.leaf_visits, id as u64);
            assert_eq!(tree.pages.stats().bytes_written, 0);
            assert_eq!(tree.next_id, 1);
            assert_eq!(std::fs::read_dir(workspace.path()).unwrap().count(), 1);
        }
        tree.remove(&root.unwrap()).unwrap();
    }
}
