use beech_core::{
    query::RowCursor,
    storage::{Leaf, Repository},
    DataType, Field, Id, InternalNode, NodeRef, NodeSource, Result, Row, Scalar, Table, TableSchema,
};
use beech_test_fixtures::build_simple_table;
use beech_write::{apply_changes, BuildOptions, Change, Writer};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
};
fn schema() -> TableSchema {
    TableSchema::new(
        vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ],
        vec![0],
    )
    .unwrap()
}
fn row(key: i32, value: i32) -> Row {
    (i64::from(key), vec![Scalar::Int32(key), Scalar::Int32(value)])
}
fn read(source: &impl NodeSource, table: &Table) -> Vec<Row> {
    RowCursor::new(source, table, vec![]).unwrap().collect::<Result<_>>().unwrap()
}

#[test]
fn insertion_orders_match_bulk_tree() {
    use beech_test_fixtures::MemoryStore;
    use beech_write::{build_table, WorkingTable};

    let ascending: Vec<_> = (0..48).collect();
    let mut shuffled = ascending.clone();
    let mut seed = 17u32;
    for i in (1..shuffled.len()).rev() {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        shuffled.swap(i, seed as usize % (i + 1));
    }
    for (target, stddev) in [(1, 1), (64, 16), (128, 32)] {
        for order in [&ascending, &ascending.iter().copied().rev().collect(), &shuffled] {
            let options = BuildOptions::new(target, stddev).unwrap();
            let store = MemoryStore::new();
            let source = Arc::new(store.node_source());
            let empty = Table::new("t", schema(), None, -1).unwrap();
            let mut working = WorkingTable::new(empty, source.clone(), options).unwrap();
            let mut rows = BTreeMap::new();
            for &key in order {
                let row = row(key, key * 2);
                working
                    .apply(Change::Insert {
                        key: vec![Scalar::Int32(key)],
                        row_id: row.0,
                        record: row.1.clone(),
                    })
                    .unwrap();
                rows.insert(key, row);
                let mut writer = store.writer();
                let actual = working.finish(&mut writer).unwrap();
                let expected =
                    build_table(&mut writer, "t".into(), schema(), rows.values().cloned(), options)
                        .unwrap();
                assert_eq!(
                    actual.root(),
                    expected.root(),
                    "target {target}, order {order:?}, inserted {key}"
                );
                writer.commit().unwrap();
                assert_eq!(
                    read(source.as_ref(), &actual),
                    rows.values().cloned().collect::<Vec<_>>()
                );
            }
        }
    }
}

#[test]
fn committed_insert_batches_match_bulk_tree() {
    use beech_test_fixtures::MemoryStore;
    use beech_write::{build_table, SortLimits, Transaction};

    let schema = TableSchema::new(
        vec![
            Field::new("group", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("payload", DataType::Binary, true),
        ],
        vec![0, 1],
    )
    .unwrap();
    let rows: Vec<_> = (0..36)
        .map(|i| {
            (
                i,
                vec![
                    Scalar::Int32((i % 3) as i32),
                    Scalar::Utf8(format!("name-{i:03}")),
                    if i % 5 == 0 { Scalar::Null } else { Scalar::Binary(vec![i as u8; (i * 7) as usize]) },
                ],
            )
        })
        .collect();
    let options = BuildOptions::new(128, 32).unwrap();
    let store = MemoryStore::new();
    let source = store.node_source();
    let mut writer = store.writer();
    let expected = build_table(&mut writer, "t".into(), schema.clone(), rows.clone(), options).unwrap();
    writer.commit().unwrap();
    let expected_rows = read(&source, &expected);
    for reverse in [false, true] {
        let mut ordered = rows.clone();
        if reverse {
            ordered.reverse();
        }
        for (batch_size, budget) in [(1, 0), (7, 1024), (36, 8 * 1024 * 1024)] {
            let mut table = Table::new("t", schema.clone(), None, -1).unwrap();
            for batch in ordered.chunks(batch_size) {
                let mut transaction = Transaction::new(schema.clone(), SortLimits::default())
                    .unwrap()
                    .with_decoded_budget(budget);
                for row in batch {
                    transaction
                        .push(Change::Insert {
                            key: schema.key_from_row(row).unwrap(),
                            row_id: row.0,
                            record: row.1.clone(),
                        })
                        .unwrap();
                }
                let previous = read(&source, &table);
                let mut writer = store.writer();
                let updated = transaction.apply(&table, &source, &mut writer, options).unwrap();
                writer.commit().unwrap();
                assert_eq!(read(&source, &table), previous, "old snapshot changed");
                table = updated;
            }
            assert_eq!(
                table.root(),
                expected.root(),
                "reverse {reverse}, batch {batch_size}, budget {budget}"
            );
            assert_eq!(read(&source, &table), expected_rows);
        }
    }
}

#[test]
fn working_scan_resumes_after_interleaved_edits() {
    use beech_test_fixtures::MemoryStore;
    use beech_write::WorkingTable;

    let schema = TableSchema::new(
        vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
        ],
        vec![0],
    )
    .unwrap();
    let key = |i| vec![Scalar::Int64(i)];
    let record = |i, value: &str| vec![Scalar::Int64(i), Scalar::Utf8(value.into())];
    let updated_value = "y".repeat(80);
    for budget in [0, 8 * 1024 * 1024] {
        let store = MemoryStore::new();
        let mut working = WorkingTable::with_decoded_budget(
            Table::new("t", schema.clone(), None, -1).unwrap(),
            Arc::new(store.node_source()),
            BuildOptions::new(256, 64).unwrap(),
            budget,
        )
        .unwrap();
        let mut scan = working.scan();
        for i in 0..100 {
            working
                .apply(Change::Insert {
                    key: key(i),
                    row_id: i,
                    record: record(i, &"x".repeat(12)),
                })
                .unwrap();
        }
        let mut seen = Vec::new();
        while let Some((i, _)) = working.next_row(&mut scan).unwrap() {
            seen.push(i);
            working
                .apply(Change::Update {
                    key: key(i),
                    row_id: i,
                    record: record(i, &updated_value),
                })
                .unwrap();
        }
        assert_eq!(seen, (0..100).collect::<Vec<_>>());
        working
            .apply(Change::Insert {
                key: key(100),
                row_id: 100,
                record: record(100, "new"),
            })
            .unwrap();
        assert!(
            working.next_row(&mut scan).unwrap().is_none(),
            "EOF stays exhausted"
        );

        let mut scan = working.scan();
        assert_eq!(
            working.next_row(&mut scan).unwrap().unwrap().1,
            record(0, &updated_value)
        );
        working.apply(Change::Delete { key: key(1) }).unwrap();
        working
            .apply(Change::Insert {
                key: key(-1),
                row_id: -1,
                record: record(-1, "behind"),
            })
            .unwrap();
        working
            .apply(Change::Update {
                key: key(2),
                row_id: 2,
                record: record(2, "ahead"),
            })
            .unwrap();
        assert_eq!(
            working.next_row(&mut scan).unwrap().unwrap().1,
            record(2, "ahead")
        );
        for i in 3..=100 {
            let row = working.next_row(&mut scan).unwrap().unwrap();
            assert_eq!(row.0, i);
            assert_eq!(row.1, record(i, if i == 100 { "new" } else { &updated_value }));
        }
        assert!(working.next_row(&mut scan).unwrap().is_none());
    }
}

#[test]
fn point_update_reuses_the_ancestor_path() {
    use beech_write::{SortLimits, Transaction};

    let (store, source, table) =
        build_simple_table("t", (0..1024).map(|i| row(i, i)).collect(), schema(), 1, 1).unwrap();
    let height = u64::from(table.root().unwrap().height());
    assert!(height >= 10);
    let mut tx = Transaction::new(schema(), SortLimits::default()).unwrap();
    tx.push(Change::Update {
        key: vec![Scalar::Int32(1023)],
        row_id: 1023,
        record: row(1023, -1).1,
    })
    .unwrap();
    let mut writer = store.writer();
    let (updated, stats) =
        tx.apply_with_stats(&table, &source, &mut writer, BuildOptions::new(1, 1).unwrap()).unwrap();
    assert!(
        stats.branch_visits <= height + 1,
        "{} visits at height {height}",
        stats.branch_visits
    );
    assert_eq!(stats.branches_staged, height);
    writer.commit().unwrap();
    assert_eq!(read(&source, &updated).last(), Some(&row(1023, -1)));
}

#[test]
fn long_suffix_repair_matches_bulk_with_no_decoded_cache() {
    use beech_write::{build_table, SortLimits, Transaction};

    let rows: Vec<_> = (0..512).map(|i| row(i, i)).collect();
    let (store, source, table) = build_simple_table("t", rows.clone(), schema(), 1, 1).unwrap();
    let options = BuildOptions::new(1, 1).unwrap();
    let mut tx = Transaction::new(schema(), SortLimits::default()).unwrap().with_decoded_budget(0);
    tx.push(Change::Insert {
        key: vec![Scalar::Int32(-1)],
        row_id: -1,
        record: row(-1, -1).1,
    })
    .unwrap();
    let mut writer = store.writer();
    let (updated, stats) = tx.apply_with_stats(&table, &source, &mut writer, options).unwrap();
    assert!(
        stats.branches_staged >= 500,
        "exercise a repair spanning the level"
    );
    let expected = build_table(
        &mut writer,
        "t".into(),
        schema(),
        [row(-1, -1)].into_iter().chain(rows.clone()),
        options,
    )
    .unwrap();
    assert_eq!(updated.root(), expected.root());
    writer.commit().unwrap();
    assert_eq!(read(&source, &table), rows);
}

struct PathOnly<'a> {
    source: &'a Repository,
    allowed: HashSet<Id>,
    visited: Mutex<HashSet<Id>>,
}
impl NodeSource for PathOnly<'_> {
    fn get_internal(&self, r: &NodeRef, s: &TableSchema) -> Result<Arc<InternalNode>> {
        assert!(self.allowed.contains(&r.id()), "read outside the edited path");
        self.visited.lock().unwrap().insert(r.id());
        self.source.get_internal(r, s)
    }
    fn open_leaf(&self, r: &NodeRef, s: &TableSchema) -> Result<Leaf> {
        assert!(self.allowed.contains(&r.id()), "read an unaffected leaf");
        self.visited.lock().unwrap().insert(r.id());
        self.source.open_leaf(r, s)
    }
}
#[test]
fn noop_only_reads_the_affected_path() {
    let rows: Vec<_> = (0..1000).map(|i| row(i, i)).collect();
    let (store, source, table) = build_simple_table("t", rows.clone(), schema(), 256, 64).unwrap();
    let mut reference = table.root().unwrap().clone();
    assert!(reference.height() > 1);
    let mut allowed = HashSet::new();
    loop {
        allowed.insert(reference.id());
        if reference.height() == 0 {
            break;
        }
        let node = source.get_internal(&reference, table.schema()).unwrap();
        let index = node.seek(table.schema(), &vec![Scalar::Int32(500)]).unwrap().unwrap();
        reference = node.children()[index].clone();
    }
    let checked = PathOnly {
        source: &source,
        allowed,
        visited: Mutex::new(HashSet::new()),
    };
    let mut writer = store.writer();
    let change = |value| Change::Update {
        key: vec![Scalar::Int32(500)],
        row_id: 500,
        record: row(500, value).1,
    };
    let mut tx = beech_write::Transaction::new(schema(), beech_write::SortLimits::default()).unwrap();
    tx.push(change(500)).unwrap();
    let (unchanged, stats) =
        tx.apply_with_stats(&table, &checked, &mut writer, BuildOptions::new(256, 64).unwrap()).unwrap();
    assert_eq!(stats.operations, 1);
    assert_eq!(stats.no_op_updates, 1);
    assert_eq!(stats.leaf_visits, 1);
    assert_eq!(stats.branch_visits, table.root().unwrap().height() as u64);
    assert_eq!(stats.leaf_writes + stats.branch_writes, 0);
    assert_eq!(stats.leaves_staged + stats.branches_staged, 0);
    assert_eq!(stats.peak_scratch_bytes, stats.input_bytes);
    assert_eq!(&unchanged, table.as_ref());
    assert_eq!(writer.num_to_commit(), 0);
    assert_eq!(*checked.visited.lock().unwrap(), checked.allowed);
    let root = apply_changes(
        [change(501)],
        &table,
        &source,
        &mut writer,
        BuildOptions::new(256, 64).unwrap(),
    )
    .unwrap();
    writer.commit().unwrap();
    let updated = root;
    let mut expected = rows.clone();
    expected[500] = row(500, 501);
    assert_eq!(read(&source, &updated), expected);
    assert_eq!(read(&source, &table), rows); // Old snapshot remains intact.
}

#[test]
fn append_repairs_branches_without_reading_earlier_leaves() {
    let rows: Vec<_> = (0..1000).map(|i| row(i, i)).collect();
    let options = BuildOptions::new(256, 64).unwrap();
    let (store, source, table) = build_simple_table("t", rows.clone(), schema(), 256, 64).unwrap();
    let mut allowed = HashSet::new();
    let mut pending = vec![table.root().unwrap().clone()];
    let mut last_leaf = None;
    while let Some(reference) = pending.pop() {
        if reference.height() == 0 {
            last_leaf = Some(reference);
        } else {
            allowed.insert(reference.id());
            let node = source.get_internal(&reference, table.schema()).unwrap();
            pending.extend(node.children().iter().rev().cloned());
        }
    }
    allowed.insert(last_leaf.unwrap().id());
    let checked = PathOnly {
        source: &source,
        allowed,
        visited: Mutex::new(HashSet::new()),
    };
    let mut writer = store.writer();
    let updated = apply_changes(
        [Change::Insert {
            key: vec![Scalar::Int32(1000)],
            row_id: 1000,
            record: row(1000, 1000).1,
        }],
        &table,
        &checked,
        &mut writer,
        options,
    )
    .unwrap();
    let expected = beech_write::build_table(
        &mut writer,
        "t".into(),
        schema(),
        rows.iter().cloned().chain([row(1000, 1000)]),
        options,
    )
    .unwrap();
    assert_eq!(updated.root(), expected.root());
    writer.commit().unwrap();
    assert_eq!(read(&source, &table), rows);
}

#[test]
fn mixed_edits_match_a_row_model_through_growth_and_deletion() {
    for options in [
        BuildOptions::new(1, 1).unwrap(),
        BuildOptions::new(128, 32).unwrap(),
    ] {
        let (store, source, initial) = build_simple_table("t", vec![], schema(), 128, 32).unwrap();
        let mut table = (*initial).clone();
        let mut model = BTreeMap::new();
        let mut seed = 7u32;
        for round in 0..60 {
            let mut changes = Vec::new();
            for _ in 0..12 {
                seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                let key = (seed % 80) as i32;
                let k = vec![Scalar::Int32(key)];
                let previous = model.remove(&key);
                let change = if previous.is_some() && seed.is_multiple_of(3) {
                    Change::Delete { key: k }
                } else {
                    model.insert(key, row(key, round));
                    if previous.is_some() {
                        Change::Update {
                            key: k,
                            row_id: i64::from(key),
                            record: row(key, round).1,
                        }
                    } else {
                        Change::Insert {
                            key: k,
                            row_id: i64::from(key),
                            record: row(key, round).1,
                        }
                    }
                };
                changes.push(change);
            }
            let mut writer = store.writer();
            let root = apply_changes(changes, &table, &source, &mut writer, options).unwrap();
            let rebuilt = beech_write::build_table(
                &mut writer,
                "t".into(),
                schema(),
                model.values().cloned(),
                options,
            )
            .unwrap();
            assert_eq!(root.root(), rebuilt.root(), "mixed edits, round {round}");
            writer.commit().unwrap();
            table = root;
            assert_eq!(read(&source, &table), model.values().cloned().collect::<Vec<_>>());
            assert_eq!(table.root().map_or(0, |r| r.row_count()), model.len() as u64);
        }
        let mut writer = store.writer();
        let root = apply_changes(
            model.keys().map(|&k| Change::Delete {
                key: vec![Scalar::Int32(k)],
            }),
            &table,
            &source,
            &mut writer,
            options,
        )
        .unwrap();
        assert!(root.root().is_none());
        writer.commit().unwrap();
    }
}

#[test]
fn disk_transaction_applies_a_large_append_and_preserves_the_old_snapshot() {
    use beech_write::{SortLimits, Transaction};
    let (store, source, table) = build_simple_table("t", vec![row(0, 0)], schema(), 256, 64).unwrap();
    let mut transaction = Transaction::new(schema(), SortLimits::new(512, 3).unwrap()).unwrap();
    for key in (1..2000).rev() {
        let row = row(key, key);
        transaction
            .push(Change::Insert {
                key: vec![Scalar::Int32(key)],
                row_id: row.0,
                record: row.1,
            })
            .unwrap();
    }
    let mut writer = store.writer();
    let updated =
        transaction.apply(&table, &source, &mut writer, BuildOptions::new(256, 64).unwrap()).unwrap();
    writer.commit().unwrap();
    assert_eq!(updated.max_row_id(), 1999);
    assert_eq!(
        read(&source, &updated),
        (0..2000).map(|key| row(key, key)).collect::<Vec<_>>()
    );
    assert_eq!(read(&source, &table), vec![row(0, 0)]);
}

#[test]
fn duplicate_inserts_fail_before_object_writes() {
    use beech_write::{SortLimits, Transaction};
    let (store, source, table) = build_simple_table("t", vec![row(0, 0)], schema(), 256, 64).unwrap();
    let mut transaction = Transaction::new(schema(), SortLimits::new(1, 2).unwrap()).unwrap();
    for key in [10, 2, 7, 10] {
        transaction
            .push(Change::Insert {
                key: vec![Scalar::Int32(key)],
                row_id: key as i64,
                record: row(key, key).1,
            })
            .unwrap();
    }
    let mut writer = store.writer();
    assert!(transaction.apply(&table, &source, &mut writer, BuildOptions::default()).is_err());
    assert_eq!(writer.num_to_commit(), 0);
}

#[test]
fn ordered_repeated_keys_stage_only_the_final_leaf() {
    use beech_write::{ObjectSink, SortLimits, Transaction};
    struct CountSink<'a, W>(&'a mut W, usize);
    impl<W: ObjectSink> ObjectSink for CountSink<'_, W> {
        fn put(&mut self, id: Id, bytes: &[u8]) -> std::io::Result<()> {
            self.1 += 1;
            self.0.put(id, bytes)
        }
    }
    let (store, source, table) = build_simple_table("t", vec![row(0, 0)], schema(), 256, 64).unwrap();
    let mut transaction = Transaction::new(schema(), SortLimits::default()).unwrap();
    transaction
        .push(Change::Insert {
            key: vec![Scalar::Int32(1)],
            row_id: 100,
            record: row(1, 1).1,
        })
        .unwrap();
    for value in 2..100 {
        transaction
            .push(Change::Update {
                key: vec![Scalar::Int32(1)],
                row_id: 100,
                record: row(1, value).1,
            })
            .unwrap();
    }
    transaction
        .push(Change::Delete {
            key: vec![Scalar::Int32(1)],
        })
        .unwrap();
    transaction
        .push(Change::Insert {
            key: vec![Scalar::Int32(1)],
            row_id: 1,
            record: row(1, 999).1,
        })
        .unwrap();
    let mut writer = store.writer();
    let mut sink = CountSink(&mut writer, 0);
    let (updated, stats) = transaction
        .apply_with_stats(&table, &source, &mut sink, BuildOptions::new(100_000, 1).unwrap())
        .unwrap();
    assert_eq!(sink.1, 1, "intermediate versions must never reach the sink");
    assert_eq!(stats.operations, 101);
    assert_eq!(stats.leaf_visits, 101);
    assert_eq!(stats.branch_visits, 0);
    assert_eq!(stats.leaf_writes, 101);
    assert_eq!(stats.leaves_staged, 1);
    assert_eq!(stats.branches_staged, 0);
    assert_eq!(stats.final_height, Some(0));
    assert_eq!(stats.peak_scratch_bytes, stats.input_bytes);
    assert!(stats.peak_decoded_bytes > 0);
    assert_eq!(stats.scratch_bytes_written, 0);
    assert!(stats.staged_bytes > 0);

    assert_eq!(updated.max_row_id(), 100);
    writer.commit().unwrap();
    assert_eq!(read(&source, &updated), vec![row(0, 0), row(1, 999)]);
    assert_eq!(read(&source, &table), vec![row(0, 0)]);
}

#[test]
fn ordered_edits_grow_collapse_empty_and_restart_the_tree() {
    use beech_write::{SortLimits, Transaction};
    let (store, source, table) = build_simple_table("t", vec![], schema(), 128, 32).unwrap();
    let mut tx = Transaction::new(schema(), SortLimits::default()).unwrap();
    for key in 0..80 {
        tx.push(Change::Insert {
            key: vec![Scalar::Int32(key)],
            row_id: key.into(),
            record: row(key, key).1,
        })
        .unwrap();
    }
    for key in (0..80).rev() {
        tx.push(Change::Delete {
            key: vec![Scalar::Int32(key)],
        })
        .unwrap();
    }
    tx.push(Change::Insert {
        key: vec![Scalar::Int32(-1)],
        row_id: 0,
        record: row(-1, 7).1,
    })
    .unwrap();
    let mut writer = store.writer();
    let updated = tx.apply(&table, &source, &mut writer, BuildOptions::new(1, 1).unwrap()).unwrap();
    assert_eq!(updated.root().unwrap().height(), 0);
    assert_eq!(updated.max_row_id(), 79);
    assert_eq!(writer.num_to_commit(), 1);
    writer.commit().unwrap();
    assert_eq!(read(&source, &updated), vec![(0, row(-1, 7).1)]);
}

#[test]
fn repeated_scratch_transactions_preserve_the_same_tree() {
    use beech_write::{SortLimits, Transaction};
    let (store, source, table) =
        build_simple_table("t", (0..50).map(|k| row(k, 0)).collect(), schema(), 256, 64).unwrap();
    let mut expected_root = None;
    for budget in [0, 1024, 8 * 1024 * 1024] {
        let mut tx = Transaction::new(schema(), SortLimits::default()).unwrap().with_decoded_budget(budget);
        for step in 0..200 {
            let key = step % 50;
            tx.push(Change::Update {
                key: vec![Scalar::Int32(key)],
                row_id: key as i64,
                record: row(key, step).1,
            })
            .unwrap();
        }
        let mut writer = store.writer();
        let (updated, stats) =
            tx.apply_with_stats(&table, &source, &mut writer, BuildOptions::new(256, 64).unwrap()).unwrap();
        writer.commit().unwrap();
        assert_eq!(
            read(&source, &updated),
            (0..50).map(|k| row(k, 150 + k)).collect::<Vec<_>>()
        );
        let root = updated.root().unwrap().id();
        if let Some(expected) = expected_root {
            assert_eq!(root, expected);
        }
        expected_root = Some(root);
        if budget == 8 * 1024 * 1024 {
            assert_eq!(stats.scratch_bytes_written, 0);
        } else {
            assert!(stats.scratch_bytes_written > 0);
        }
        assert!(stats.peak_decoded_bytes <= budget as u64);
    }
}
