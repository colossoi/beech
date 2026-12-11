use crate::transaction::records;
use crate::{batch_from_rows, transaction::RefRecord, BuildOptions, Change, ObjectSink, Transaction};
use beech_core::{
    codec::{self, EncodedNode},
    query::{RowCursor, ScanRequest},
    BeechError, InternalNode, NodeRef, NodeSource, Result, Row, Table, TableSchema,
};
use beech_disk::{SortLimits, Spool, Workspace};
use beech_shaper::ProbShaper;

/// Spool and externally sort incoming rows, then stream the tree into the sink.
pub fn build_table<W: ObjectSink>(
    writer: &mut W,
    name: String,
    schema: TableSchema,
    rows: impl IntoIterator<Item = Row>,
    options: BuildOptions,
) -> Result<Table> {
    build_rows(writer, name, schema, rows.into_iter().map(Ok), options)
}

fn build_rows(
    writer: &mut impl ObjectSink,
    name: String,
    schema: TableSchema,
    rows: impl IntoIterator<Item = Result<Row>>,
    options: BuildOptions,
) -> Result<Table> {
    Table::new(name.clone(), schema.clone(), None, -1)?;
    let mut transaction = Transaction::new(schema.clone(), SortLimits::default())?;
    for row in rows {
        let row = row?;
        transaction.push(Change::Insert {
            key: schema.key_from_row(&row)?,
            row_id: row.0,
            record: row.1,
        })?;
    }
    transaction.build(name, writer, options)
}

/// Build a secondary index from an immutable table and return its updated descriptor.
/// Publish the descriptor with the same writer that stages the index nodes.
pub fn build_index(
    writer: &mut impl ObjectSink,
    source: &impl NodeSource,
    table: &Table,
    name: String,
    columns: Vec<usize>,
    options: BuildOptions,
) -> Result<Table> {
    if name.is_empty() || table.indexes().contains_key(&name) {
        return Err(BeechError::Schema(format!(
            "empty or duplicate index name {name:?}"
        )));
    }
    let (projection, schema) = table.schema().index_layout(&columns)?;
    let mut request = ScanRequest::all(table);
    request.projection = projection;
    let rows = RowCursor::with_request(source, table, request)?;
    let index = build_rows(writer, name.clone(), schema, rows, options)?;
    table.clone().with_index(name, columns, index.root().cloned())
}

fn save_node(writer: &mut impl ObjectSink, node: EncodedNode) -> Result<NodeRef> {
    writer.put(node.reference().id(), node.bytes())?;
    Ok(node.reference().clone())
}
pub(crate) type Nodes = Spool;
pub(crate) fn build_leaves(
    writer: &mut impl ObjectSink,
    schema: &TableSchema,
    rows: impl IntoIterator<Item = Result<Row>>,
    options: BuildOptions,
    workspace: &Workspace,
) -> Result<Nodes> {
    let mut level = Nodes::new(workspace)?;
    shape(
        rows,
        options,
        1,
        codec::thrift::encode_row_for_splitting,
        |batch| {
            let reference = RefRecord::new(&save_node(
                writer,
                codec::parquet::encode_leaf(schema, &batch_from_rows(schema, &batch)?)?,
            )?);
            level.append(|out| reference.write(out))?;
            Ok(())
        },
    )?;
    Ok(level)
}
pub(crate) fn finish_tree(
    writer: &mut impl ObjectSink,
    schema: &TableSchema,
    mut level: Nodes,
    options: BuildOptions,
    workspace: &Workspace,
) -> Result<Option<NodeRef>> {
    while level.len() > 1 {
        level = build_parents(writer, schema, level, options, workspace)?;
    }
    records(level.reader()?, RefRecord::read).next().map(|r| r?.node(schema)).transpose()
}
pub(crate) fn build_parents(
    writer: &mut impl ObjectSink,
    schema: &TableSchema,
    mut level: Nodes,
    options: BuildOptions,
    workspace: &Workspace,
) -> Result<Nodes> {
    let mut output = Nodes::new(workspace)?;
    let children = records(level.reader()?, RefRecord::read).map(|r| r?.node(schema));
    shape(
        children,
        options,
        2,
        |child| codec::thrift::encode_key(child.max_key()),
        |children| {
            let height = children[0]
                .height()
                .checked_add(1)
                .ok_or_else(|| BeechError::InvalidNode("tree height overflow".into()))?;
            let node = save_node(
                writer,
                codec::thrift::encode_internal(&InternalNode::new(schema, height, children)?, schema)?,
            )?;
            output.append(|writer| RefRecord::new(&node).write(writer))?;
            Ok(())
        },
    )?;
    Ok(output)
}

// Bulk construction and incremental boundary repair must use the same chunker,
// including the final short branch's merge into its predecessor.
pub(crate) struct Shaping<T> {
    options: BuildOptions,
    minimum: usize,
    shaper: ProbShaper,
    size: usize,
    group: Vec<T>,
    pending: Vec<T>,
}
impl<T> Shaping<T> {
    pub(crate) fn new(options: BuildOptions, minimum: usize) -> Self {
        Self {
            options,
            minimum,
            shaper: ProbShaper::new(options.target_bytes, options.stddev_bytes),
            size: 0,
            group: vec![],
            pending: vec![],
        }
    }
    pub(crate) fn push(&mut self, item: T, bytes: &[u8]) -> Option<Vec<T>> {
        self.size = self.size.saturating_add(bytes.len());
        let split =
            self.shaper.is_complete(bytes) || self.size >= self.options.target_bytes.saturating_mul(4);
        self.group.push(item);
        if !split || self.group.len() < self.minimum {
            return None;
        }
        self.size = 0;
        self.shaper = ProbShaper::new(self.options.target_bytes, self.options.stddev_bytes);
        let group = std::mem::take(&mut self.group);
        let output = if self.minimum == 1 { group } else { std::mem::replace(&mut self.pending, group) };
        (!output.is_empty()).then_some(output)
    }
    pub(crate) fn at_boundary(&self) -> bool {
        self.group.is_empty()
    }
    pub(crate) fn finish(mut self) -> impl Iterator<Item = Vec<T>> {
        if self.group.len() < self.minimum {
            self.pending.append(&mut self.group);
        }
        [self.pending, self.group].into_iter().filter(|group| !group.is_empty())
    }
}

pub(crate) fn shape<T>(
    items: impl IntoIterator<Item = Result<T>>,
    options: BuildOptions,
    minimum: usize,
    bytes: impl Fn(&T) -> Result<Vec<u8>>,
    mut emit: impl FnMut(Vec<T>) -> Result<()>,
) -> Result<()> {
    let mut shaping = Shaping::new(options, minimum);
    for item in items {
        let item = item?;
        let bytes = bytes(&item)?;
        if let Some(group) = shaping.push(item, &bytes) {
            emit(group)?;
        }
    }
    for group in shaping.finish() {
        emit(group)?;
    }
    Ok(())
}
