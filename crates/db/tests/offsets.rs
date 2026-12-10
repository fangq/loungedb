//! `_all_docs` offsets from the id blocks, against counting.

use std::ops::Bound;

use lounge_db::{AllDocsQuery, Database, Doc, UpdateOptions};
use lounge_revtree::Rev;
use lounge_storage::{Reader, Table};

fn doc(id: &str) -> Doc {
    Doc::from_json(serde_json::json!({ "_id": id }).into()).unwrap()
}

fn check(db: &Database, live: &[String]) {
    for start in ["", "d0000", "d0100", "d0555", "d0999", "e"] {
        for descending in [false, true] {
            for inclusive_end in [true, false] {
                let q = AllDocsQuery {
                    start: (!start.is_empty()).then(|| start.to_string()),
                    descending,
                    inclusive_end,
                    end: descending.then(|| "d0050".to_string()),
                    limit: Some(1),
                    ..Default::default()
                };
                let want = if start.is_empty() {
                    0
                } else if descending {
                    live.iter().filter(|i| i.as_str() > start).count()
                } else {
                    live.iter().filter(|i| i.as_str() < start).count()
                };
                let got = db.all_docs(&q).unwrap();
                assert_eq!(got.offset, want as u64, "{start} {descending}");
                assert_eq!(got.total_rows, live.len() as u64);
            }
        }
    }
}

#[test]
fn offsets_follow_updates_deletions_and_purges() {
    let dir = std::env::temp_dir().join(format!("lounge-offsets-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("db.redb");
    let db = Database::open("o", &path).unwrap();
    let ids: Vec<String> = (0..1000).map(|i| format!("d{:04}", (i * 7) % 1000)).collect();
    let revs = db
        .update_docs(ids.iter().map(|i| doc(i)).collect(), UpdateOptions::default())
        .unwrap();
    let mut live: Vec<String> = ids.clone();
    check(&db, &live);
    // delete a third, purge another tenth
    let mut dels = Vec::new();
    for (i, (id, r)) in ids.iter().zip(&revs).enumerate() {
        if i % 3 == 0 {
            let mut d = doc(id);
            d.deleted = true;
            let r: Rev = r.clone().unwrap();
            d.revs = lounge_db::Revs {
                start: r.pos,
                ids: vec![r.id],
            };
            dels.push(d);
        }
    }
    db.update_docs(dels, UpdateOptions::default()).unwrap();
    live = ids
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 3 != 0)
        .map(|(_, s)| s.clone())
        .collect();
    check(&db, &live);
    let purge: Vec<(String, Vec<Rev>)> = ids
        .iter()
        .zip(&revs)
        .enumerate()
        .filter(|(i, _)| i % 10 == 1)
        .map(|(_, (id, r))| (id.clone(), vec![r.clone().unwrap()]))
        .collect();
    db.purge(&purge).unwrap();
    live = ids
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 3 != 0 && i % 10 != 1)
        .map(|(_, s)| s.clone())
        .collect();
    live.sort();
    check(&db, &live);
    // a file from before the id blocks gets them when opened
    let mut w = db.write_txn().unwrap();
    let mut keys = Vec::new();
    w.scan(
        Table::new("id_blocks"),
        Bound::Unbounded,
        Bound::Unbounded,
        false,
        &mut |k, _| {
            keys.push(k.to_vec());
            true
        },
    )
    .unwrap();
    assert!(keys.len() > 1, "blocks split");
    for k in keys {
        w.delete(Table::new("id_blocks"), &k).unwrap();
    }
    w.delete(Table::new("meta"), b"id_blocks").unwrap();
    w.commit().unwrap();
    drop(db);
    let db = Database::open("o", &path).unwrap();
    check(&db, &live);
    // and a file with blocks but not their groups gets the groups
    let groups = |db: &Database| {
        let r = db.read_txn().unwrap();
        let mut keys = Vec::new();
        r.scan(
            Table::new("id_groups"),
            Bound::Unbounded,
            Bound::Unbounded,
            false,
            &mut |k, _| {
                keys.push(k.to_vec());
                true
            },
        )
        .unwrap();
        keys
    };
    let mut w = db.write_txn().unwrap();
    for k in groups(&db) {
        w.delete(Table::new("id_groups"), &k).unwrap();
    }
    w.put(Table::new("meta"), b"id_blocks", &[1]).unwrap();
    w.commit().unwrap();
    assert!(groups(&db).is_empty());
    drop(db);
    let db = Database::open("o", &path).unwrap();
    assert!(!groups(&db).is_empty(), "groups made on open");
    check(&db, &live);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
