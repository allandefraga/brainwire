//! Rows that come to one node get what each would by itself.
use super::super::order::tests::{begin, graph, query, rows, Rng};
use super::super::parallel::tests as parallel;
use std::cell::Cell;

thread_local! {
    /// Every row is matched step by step.
    pub(super) static OFF: Cell<bool> = const { Cell::new(false) };
    pub(super) static FOUND: Cell<usize> = const { Cell::new(0) };
}

/// Many ways to a few nodes, and hops of another type from there.
fn onward(rng: &mut Rng) -> String {
    let label = |rng: &mut Rng| rng.pick(&["", "", ":A", ":B", ":C", " {k: 1}", ":B {j: 0}"]);
    let mut query = rng
        .pick(&[
            "MATCH (z)-[:R|P]-(a)",
            "MATCH (z), (a) MATCH (z)--(a)",
            "MATCH (z)-[:P]-(y)-[:P]-(a)",
            "MATCH (z)<-[y:P]-(a)",
            "MATCH (z:B)-[:R]-(a)",
            "MATCH (z) OPTIONAL MATCH (z)-[:R]-(a)",
        ])
        .to_string();
    let mut names = vec!["z", "a"];
    for name in ["m", "n", "o"].into_iter().take(1 + rng.below(3)) {
        query += rng.pick(&[
            "-[:S]-",
            "-[:S]->",
            "-[:T]-",
            "<-[:T]-",
            "-[:R]-",
            "-[:S|T]-",
            "-[:T*0..2]-",
            "-[:P]-",
            "-[e:T]-",
        ]);
        if query.matches("[e:").count() > 1 {
            query = query.replacen("[e:", "[:", 1);
        }
        let shown = rng.below(3) > 0;
        query += &format!("({}{})", if shown { name } else { "" }, label(rng));
        if shown {
            names.push(name);
        }
    }
    query += rng.pick(&["", "", "", ", (a)-[:S]-(p)", ", (a)-[:P]-(p)"]);
    let last = *names.last().expect("two at least");
    let mut tests = vec![];
    for _ in 0..rng.below(3) {
        tests.push(match rng.below(6) {
            0 => format!("{last}.k = 1"),
            1 => "a.j <> 0".into(),
            2 => format!("{last}.k <> a.k"),
            3 => format!("{last}.k >= z.k"),
            4 => format!("1 / {last}.k > 0"),
            _ => "a.k IN [0, 2]".into(),
        });
    }
    if !tests.is_empty() {
        query += &format!(" WHERE {}", tests.join(" AND "));
    }
    // What a `WITH` asks is asked with the last step.
    query += rng.pick(&["", "", " WITH * WHERE z.k < a.j", " WITH * WHERE a.k >= 1"]);
    let ids: Vec<_> = names.iter().map(|name| format!("id({name})")).collect();
    if query.contains("[e:") && rng.below(2) == 0 {
        return query + " RETURN type(e), id(e), " + &ids.join(", ");
    }
    match rng.below(4) {
        0 => query + " RETURN count(*)",
        1 => query + " RETURN id(z), count(*)",
        2 => query + &format!(" RETURN id(z) AS i, id({last}) AS j ORDER BY i, j LIMIT 5"),
        _ => query + " RETURN " + &ids.join(", "),
    }
}

#[test]
fn rows_that_come_to_one_node_get_what_each_would_alone() {
    let mut rng = Rng(41);
    let (mut some, mut failed) = (0, 0);
    // Another thread does not know what is off.
    parallel::OFF.set(true);
    FOUND.set(0);
    for case in 0..40 {
        let (_dir, db) = graph(&mut rng, case % 3 != 0);
        for at in 0..60 {
            let query = match at % 4 {
                0 => query(&mut rng),
                _ => onward(&mut rng),
            };
            for reader in [None, Some("alice")] {
                let [alone, shared] = [true, false].map(|off| {
                    OFF.set(off);
                    rows(&mut begin(&db, reader), &query)
                });
                assert_eq!(shared, alone, "{reader:?}: {query}");
                failed += usize::from(shared.is_err());
                some += usize::from(shared.is_ok_and(|rows| rows.len() > 1));
            }
        }
    }
    let found = FOUND.get();
    assert!(
        some > 600 && failed > 50 && found > 10_000,
        "{some} {failed} {found}"
    );
}

/// What a transaction changed is seen by its next question.
#[test]
fn what_follows_is_found_again_after_a_change() {
    let (_dir, db) = graph(&mut Rng(3), false);
    let mut tx = begin(&db, None);
    let all = "MATCH (:B)-[:R|P]-(b:B)-[:S]->(:C) RETURN count(*)";
    assert_ne!(rows(&mut tx, all).unwrap(), ["[Value(Int(0))]"]);
    rows(&mut tx, "MATCH (:B)-[s:S]->() DELETE s").unwrap();
    assert_eq!(rows(&mut tx, all).unwrap(), ["[Value(Int(0))]"]);
}
