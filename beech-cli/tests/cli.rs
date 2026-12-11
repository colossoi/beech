use serde_json::Value;
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};
fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_beech-cli")).args(args).output().unwrap()
}
fn success(args: &[&str]) -> Output {
    let output = cli(args);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}
fn load(dir: &Path, table: &str, csv: &str, mode: &str) -> Output {
    let input = dir.join("input.csv");
    fs::write(&input, csv).unwrap();
    cli(&[
        "load-csv",
        input.to_str().unwrap(),
        "-o",
        dir.to_str().unwrap(),
        "-t",
        table,
        "--mode",
        mode,
        "--target-node-size",
        "64",
        "--node-size-stddev",
        "16",
    ])
}
fn load_ok(dir: &Path, table: &str, csv: &str, mode: &str) {
    let out = load(dir, table, csv, mode);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}
fn info(dir: &Path) -> Value {
    serde_json::from_slice(&success(&["info", "-d", dir.to_str().unwrap()]).stdout).unwrap()
}
fn sqlite(dir: &Path, table: &str) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    beech_sqlite3::create_beech_module(&conn).unwrap();
    conn.execute_batch(&format!(
        "CREATE VIRTUAL TABLE data USING beech('{}', '{}')",
        dir.display().to_string().replace('\'', "''"),
        table
    ))
    .unwrap();
    conn
}

#[test]
fn native_index_transaction_and_reopen() {
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    let repo = path.to_str().unwrap();
    success(&[
        "create-table",
        "-o",
        repo,
        "-t",
        "events",
        "--column",
        "source:Utf8",
        "--column",
        "seq:Int64",
        "--column",
        "tenant:Utf8",
        "--column",
        "kind:Utf8",
        "--column",
        "occurred_at:Int64",
        "--column",
        "message:Utf8",
        "--key-columns",
        "source,seq",
    ]);
    success(&[
        "create-index",
        "-o",
        repo,
        "-t",
        "events",
        "--index-name",
        "by_tenant_kind_time",
        "--key-columns",
        "tenant,kind,occurred_at",
    ]);
    let root = || fs::read(path.join("root")).unwrap();
    let empty = root();
    let db = path.join("client.sqlite");
    let open = || {
        let conn = rusqlite::Connection::open(&db).unwrap();
        beech_sqlite3::create_beech_module(&conn).unwrap();
        conn
    };
    let conn = open();
    conn.execute_batch(&format!(
        "CREATE VIRTUAL TABLE e USING beech('{}','events')",
        repo.replace('\'', "''")
    ))
    .unwrap();
    let query = "SELECT message FROM e WHERE tenant=? AND kind=? AND occurred_at>=? AND occurred_at<? ORDER BY occurred_at";
    let messages = |conn: &rusqlite::Connection, low: i64, high: i64| {
        let mut rows = conn
            .prepare(query)
            .unwrap()
            .query_map(rusqlite::params!["0007", "event", low, high], |r| {
                r.get::<_, String>(0)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows.sort(); // SQL leaves the order of equal timestamps unspecified.
        rows
    };
    {
        let mut insert = conn.prepare("INSERT INTO e VALUES(?,?,?,?,?,?)").unwrap();
        let mut exists = conn.prepare("SELECT EXISTS(SELECT 1 FROM e WHERE source=? AND seq=?)").unwrap();
        conn.execute_batch("BEGIN").unwrap();
        for (seq, message) in [(2, "second"), (1, "first"), (1, "duplicate")] {
            if !exists.query_row(("feed", seq), |r| r.get::<_, bool>(0)).unwrap() {
                insert.execute(rusqlite::params!["feed", seq, "0007", "event", 10, message]).unwrap();
            }
        }
        assert_eq!(messages(&conn, 10, 11), ["first", "second"]);
        assert_eq!(root(), empty);
        conn.execute_batch("COMMIT").unwrap();
        let committed = root();
        assert_ne!(committed, empty);
        conn.execute_batch("BEGIN").unwrap();
        assert!(exists.query_row(("feed", 1), |r| r.get::<_, bool>(0)).unwrap());
        insert.execute(rusqlite::params!["feed", 3, "0007", "event", 10, "third"]).unwrap();
        assert_eq!(messages(&conn, 10, 11), ["first", "second", "third"]);
        conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(root(), committed);
    }
    drop(conn);
    let conn = open();
    assert_eq!(messages(&conn, 10, 11), ["first", "second"]);
    assert!(messages(&conn, 9, 10).is_empty());
    assert!(messages(&conn, 11, 12).is_empty());
    let details = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
        .unwrap()
        .query_map(rusqlite::params!["0007", "event", 10, 11], |r| {
            r.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        details.iter().any(|line| line.contains("by_tenant_kind_time")),
        "{details:?}"
    );
    assert!(
        !details.iter().any(|line| line.contains("TEMP B-TREE")),
        "{details:?}"
    );
}

#[test]
fn build_index_on_existing_rows_and_maintain_it_across_edits() {
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    load_ok(path, "t", "a,b,v\n1,3,old\n2,3,other\n0,8,early\n", "replace");
    success(&[
        "create-index",
        "-o",
        path.to_str().unwrap(),
        "-t",
        "t",
        "--index-name",
        "by_b",
        "--key-columns",
        "b,a",
    ]);
    let conn = sqlite(path, "t");
    let ordered = conn
        .prepare("SELECT a FROM data WHERE b IN (3,8) ORDER BY a")
        .unwrap()
        .query_map([], |r| r.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(ordered, [0, 1, 2]);
    conn.execute_batch(
        "BEGIN; UPDATE data SET a=4,b=7,v='moved' WHERE b=3 AND a=1;
        DELETE FROM data WHERE b=3; COMMIT;",
    )
    .unwrap();
    drop(conn);
    let conn = sqlite(path, "t");
    assert_eq!(
        conn.query_row("SELECT v FROM data WHERE b=7", [], |r| r.get::<_, String>(0)).unwrap(),
        "moved"
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM data WHERE b=3", [], |r| r.get::<_, i64>(0)).unwrap(),
        0
    );
}
#[test]
fn csv_replace_insert_info_inspect_and_sqlite_round_trip() {
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    load_ok(path, "items", "id,name\n3,three\n1,one\n", "replace");
    let original_root = fs::read(path.join("root")).unwrap();
    load_ok(path, "items", "id,name\n2,two\n4,four\n", "insert");
    assert_ne!(fs::read(path.join("root")).unwrap(), original_root);
    let metadata = info(path);
    assert_eq!(metadata["tables"][0]["total_rows"], 4);
    let root = metadata["tables"][0]["root_node"].as_str().unwrap();
    let inspection: Value =
        serde_json::from_slice(&success(&["inspect", "-d", path.to_str().unwrap(), root]).stdout).unwrap();
    assert_eq!(inspection["num_rows"], 4);
    let by_path: Value =
        serde_json::from_slice(&success(&["inspect", path.join(root).to_str().unwrap()]).stdout).unwrap();
    assert_eq!(inspection, by_path);
    let conn = sqlite(path, "items");
    let mut stmt = conn.prepare("SELECT rowid, id, name FROM data ORDER BY id").unwrap();
    let rows = stmt
        .query_map([], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, 1, "one".into()),
            (2, 2, "two".into()),
            (0, 3, "three".into()),
            (3, 4, "four".into())
        ]
    );
}
#[test]
fn failed_insert_leaves_root_and_rows_unchanged() {
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    load_ok(path, "items", "id,name\n1,one\n", "replace");
    let root = fs::read(path.join("root")).unwrap();
    for csv in [
        "id,name\n1,duplicate\n",
        "id,name\n2,a\n2,b\n",
        "id,name\nwrong,type\n",
        "id,other\n2,two\n",
    ] {
        let result = load(path, "items", csv, "insert");
        assert!(!result.status.success());
        assert_eq!(fs::read(path.join("root")).unwrap(), root);
        assert_eq!(
            sqlite(path, "items")
                .query_row("SELECT count(*) FROM data", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}
#[test]
fn replacing_one_table_preserves_others_and_inspects_their_schema() {
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    load_ok(path, "a", "id,value\n1,alpha\n", "replace");
    load_ok(path, "z", "name,active\nz,true\n", "replace");
    load_ok(path, "a", "id,value\n2,beta\n", "replace");
    let metadata = info(path);
    assert_eq!(metadata["tables"].as_array().unwrap().len(), 2);
    let root = metadata["tables"][1]["root_node"].as_str().unwrap();
    let inspection: Value =
        serde_json::from_slice(&success(&["inspect", "-d", path.to_str().unwrap(), root]).stdout).unwrap();
    assert_eq!(inspection["node_type"], "leaf");
    assert!(inspection["keys"][0].as_str().unwrap().contains('z'));
    assert_eq!(
        sqlite(path, "z").query_row("SELECT name FROM data", [], |r| r.get::<_, String>(0)).unwrap(),
        "z"
    );
}
#[test]
fn csv_inference_uses_whole_column_and_supports_headerless_keys() {
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    load_ok(path, "mixed", "id,value\n1,123\n2,text\n", "replace");
    assert_eq!(
        sqlite(path, "mixed")
            .query_row("SELECT value FROM data WHERE id = 1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "123"
    );
    let input = path.join("headerless.csv");
    fs::write(&input, "x,3\ny,4\n").unwrap();
    success(&[
        "load-csv",
        input.to_str().unwrap(),
        "-o",
        path.to_str().unwrap(),
        "-t",
        "plain",
        "--has-headers",
        "false",
        "--key-columns",
        "col_0",
    ]);
    assert_eq!(
        sqlite(path, "plain").query_row("SELECT count(*) FROM data", [], |r| r.get::<_, i64>(0)).unwrap(),
        2
    );
}
#[test]
fn invalid_build_options_fail_without_publication() {
    let dir = beech_disk::Workspace::new().unwrap();
    let input = dir.path().join("input.csv");
    fs::write(&input, "id\n1\n").unwrap();
    let out = cli(&[
        "load-csv",
        input.to_str().unwrap(),
        "-o",
        dir.path().to_str().unwrap(),
        "--target-node-size",
        "0",
    ]);
    assert!(!out.status.success());
    assert!(!dir.path().join("root").exists());
}

#[test]
fn csv_large_integers_do_not_lose_precision() {
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    load_ok(path, "unsigned", "id,value\n1,18446744073709551615\n", "replace");
    assert_eq!(
        sqlite(path, "unsigned")
            .query_row("SELECT value FROM data", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "18446744073709551615"
    );
    load_ok(path, "mixed", "id,value\n1,9007199254740993\n2,1.5\n", "replace");
    assert_eq!(
        sqlite(path, "mixed")
            .query_row("SELECT value FROM data WHERE id = 1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "9007199254740993"
    );
    load_ok(
        path,
        "huge",
        "id,value\n1,999999999999999999999999999999999999999999999\n",
        "replace",
    );
    assert_eq!(
        sqlite(path, "huge").query_row("SELECT value FROM data", [], |r| r.get::<_, String>(0)).unwrap(),
        "999999999999999999999999999999999999999999999"
    );
}

#[test]
fn insert_uses_persisted_high_water_mark_after_all_rows_are_deleted() {
    use beech_core::{
        codec,
        storage::{FileStore, Repository},
        Id, Scalar,
    };
    use beech_write::{apply_changes, publish_table, BuildOptions, Change, FileWriter, Writer};
    use std::sync::Arc;
    let dir = beech_disk::Workspace::new().unwrap();
    let path = dir.path();
    load_ok(path, "items", "id,name\n1,one\n2,two\n", "replace");
    let repository = Arc::new(Repository::new(FileStore::new(path)));
    let root = Id::from_hex(fs::read_to_string(path.join("root")).unwrap().trim()).unwrap();
    let snapshot = repository.snapshot(root).unwrap();
    let table = snapshot.table("items").unwrap();
    assert_eq!(table.max_row_id(), 1);
    let mut writer = FileWriter::new(path).unwrap();
    let empty = apply_changes(
        [1, 2].map(|id| Change::Delete {
            key: vec![Scalar::Int64(id)],
        }),
        &table,
        &snapshot,
        &mut writer,
        BuildOptions::default(),
    )
    .unwrap();
    assert!(empty.root().is_none());
    assert_eq!(empty.max_row_id(), 1);
    publish_table(
        &mut writer,
        &empty,
        snapshot.transaction().tables().clone(),
        Some(codec::thrift::encode_transaction(snapshot.transaction()).unwrap().id()),
    )
    .unwrap();
    writer.commit().unwrap();
    load_ok(path, "items", "id,name\n3,three\n", "insert");
    assert_eq!(info(path)["tables"][0]["max_row_id"], 2);
    let rowid: i64 = sqlite(path, "items").query_row("SELECT rowid FROM data", [], |r| r.get(0)).unwrap();
    assert_eq!(rowid, 2);

    // Exhausted allocation must fail without changing the published snapshot.
    let mut writer = FileWriter::new(path).unwrap();
    let exhausted = empty.with_max_row_id(i64::MAX);
    publish_table(&mut writer, &exhausted, Default::default(), None).unwrap();
    writer.commit().unwrap();
    let before = fs::read(path.join("root")).unwrap();
    let result = load(path, "items", "id,name\n4,four\n", "insert");
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("row ID overflow"));
    assert_eq!(fs::read(path.join("root")).unwrap(), before);
}
