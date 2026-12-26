//! `CREATE DATABASE`, `DROP DATABASE` and `SHOW DATABASES` while the server runs
//! (docs/multi-graph-backoffice.md). The server runs them, not the Cypher engine. Each takes
//! effect at once, whatever the transaction it was sent in does next.
use super::{error, forbidden, graph_access};
use crate::databases::Databases;
use brainwire_bolt::auth::AccessContext;
use brainwire_bolt::packstream::PackValue;
use brainwire_bolt::session::{EngineError, QueryResult};

#[derive(Debug, PartialEq, Eq)]
enum Ddl {
    Create { name: String, lenient: bool },
    Drop { name: String, lenient: bool },
    Show,
}

/// `None` when `query` is none of these statements; an error when it only begins like one.
fn parse(query: &str) -> Option<Result<Ddl, String>> {
    let query = query.trim().trim_end_matches(';');
    let mut words = query.split_whitespace();
    let mut next = || words.next().unwrap_or_default();
    let is = |word: &str, keyword: &str| word.eq_ignore_ascii_case(keyword);
    let (verb, object) = (next(), next());
    if is(verb, "SHOW") && is(object, "DATABASES") {
        return Some(match next() {
            "" => Ok(Ddl::Show),
            _ => Err("SHOW DATABASES takes nothing after it".into()),
        });
    }
    let create = is(verb, "CREATE");
    if !(create || is(verb, "DROP")) || !is(object, "DATABASE") {
        return None;
    }
    let name = next();
    let name = name
        .strip_prefix('`')
        .and_then(|name| name.strip_suffix('`'))
        .unwrap_or(name)
        .to_owned();
    let rest: Vec<_> = std::iter::from_fn(|| Some(next()).filter(|word| !word.is_empty()))
        .map(str::to_ascii_uppercase)
        .collect();
    let lenient = match (create, rest.join(" ").as_str()) {
        (_, "") => false,
        (true, "IF NOT EXISTS") | (false, "IF EXISTS") => true,
        _ => {
            return Some(Err(
                "write CREATE DATABASE name [IF NOT EXISTS] or DROP DATABASE name [IF EXISTS]"
                    .into(),
            ))
        }
    };
    if !crate::databases::valid_name(&name) {
        return Some(Err(format!(
            "invalid database name {name:?}: up to 128 letters, digits, _ and -"
        )));
    }
    Some(Ok(if create {
        Ddl::Create { name, lenient }
    } else {
        Ddl::Drop { name, lenient }
    }))
}

/// Does `query` create or drop a database, whatever becomes of its transaction?
pub(super) fn changes(query: &str) -> bool {
    matches!(
        parse(query),
        Some(Ok(Ddl::Create { .. } | Ddl::Drop { .. }))
    )
}

/// `None` when `query` is none of these statements; otherwise its result. `graph` is the
/// session's database, `restricted` a transaction that reads for a caller, `write` false in a
/// read-mode transaction, which changes nothing whoever asks.
pub(super) fn call(
    query: &str,
    access: &AccessContext,
    restricted: bool,
    write: bool,
    databases: &Databases,
    graph: &str,
) -> Option<Result<QueryResult, EngineError>> {
    let ddl = match parse(query)? {
        Ok(ddl) => ddl,
        Err(why) => return Some(Err(error("Neo.ClientError.Statement.SyntaxError", why))),
    };
    // Creating or dropping takes an instance admin who may also write to that name.
    let may = |name: &str| {
        !restricted
            && write
            && graph_access(access, name).is_ok_and(|granted| granted.write)
            && super::online_admin::is_admin(access)
    };
    let failed = |why: String| error("Neo.ClientError.Statement.ExecutionFailed", why);
    let nothing = QueryResult {
        fields: vec![],
        rows: vec![],
        memory: None,
        summary: vec![],
    };
    Some(match ddl {
        Ddl::Show => Ok(show(access, databases)),
        Ddl::Create { name, .. } | Ddl::Drop { name, .. } if !may(&name) => Err(forbidden()),
        Ddl::Create { name, lenient } => match databases.create_online(&name) {
            Ok(created) if created || lenient => Ok(nothing),
            Ok(_) => Err(error(
                "Neo.ClientError.Database.ExistingDatabaseFound",
                format!("database {name:?} already exists"),
            )),
            Err(why) => Err(failed(why)),
        },
        Ddl::Drop { name, .. } if name == graph => Err(failed(format!(
            "this session uses database {name:?}: drop it from a session on another one"
        ))),
        Ddl::Drop { name, lenient } => match databases.drop_online(&name) {
            Ok(dropped) if dropped || lenient => Ok(nothing),
            Ok(_) => Err(error(
                "Neo.ClientError.Database.DatabaseNotFound",
                format!("database {name:?} does not exist"),
            )),
            Err(why) => Err(failed(why)),
        },
    })
}

/// The databases the caller has a grant on, and only those.
fn show(access: &AccessContext, databases: &Databases) -> QueryResult {
    let text = |value: &str| PackValue::String(value.into());
    let mut rows = Vec::new();
    for (name, status) in databases.statuses() {
        let Ok(granted) = graph_access(access, &name) else {
            continue;
        };
        rows.push(vec![
            text(&name),
            text(if granted.write {
                "read-write"
            } else {
                "read-only"
            }),
            text(status),
            PackValue::Bool(name == databases.default_name()),
        ]);
    }
    QueryResult {
        fields: ["name", "access", "currentStatus", "default"]
            .map(String::from)
            .to_vec(),
        rows,
        memory: None,
        summary: vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(dir: &std::path::Path) -> std::sync::Arc<Databases> {
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.to_path_buf();
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        std::sync::Arc::new(Databases::open_all(&config).unwrap())
    }

    fn run(
        databases: &std::sync::Arc<Databases>,
        access: &AccessContext,
        graph: &str,
        query: &str,
    ) -> Result<Vec<Vec<PackValue>>, String> {
        use brainwire_bolt::session::QueryEngine;
        let databases = std::sync::Arc::clone(databases);
        let mut engine = match access {
            AccessContext::Unrestricted => super::super::DbEngine::new(databases, "default".into()),
            _ => super::super::DbEngine::new_protected(databases, "default".into()),
        };
        engine.set_access(access.clone()).unwrap();
        engine.begin(Some(graph)).map_err(|e| e.code)?;
        let answer = engine
            .run(Some(graph), query, &PackValue::Map(vec![]))
            .map(|result| result.rows)
            .map_err(|e| e.code)
            .map(|mut rows| {
                while engine.deferred_rows() > 0 {
                    rows.extend(engine.pull(1000, false).unwrap());
                }
                rows
            });
        engine.commit().ok();
        answer
    }

    fn named(rows: Vec<Vec<PackValue>>) -> Vec<String> {
        rows.iter()
            .map(|row| match &row[0] {
                PackValue::String(name) => name.clone(),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn graphs_come_and_go_while_the_server_runs() {
        let dir = tempfile::tempdir().unwrap();
        let databases = server(dir.path());
        let ask =
            |graph: &str, query: &str| run(&databases, &AccessContext::Unrestricted, graph, query);
        for name in ["a", "b"] {
            ask("default", &format!("CREATE DATABASE {name}")).unwrap();
            ask(name, "CALL db.createLabel('P')").unwrap();
            ask(name, &format!("CREATE (:P {{entity_id: '{name}'}})")).unwrap();
        }
        assert_eq!(
            ask("default", "CREATE DATABASE a").unwrap_err(),
            "Neo.ClientError.Database.ExistingDatabaseFound"
        );
        ask("default", "CREATE DATABASE a IF NOT EXISTS").unwrap();
        let of = |graph: &str| ask(graph, "MATCH (p:P) RETURN p.entity_id").map(named);
        assert_eq!(of("a").unwrap(), ["a"]);
        assert_eq!(
            named(ask("default", "SHOW DATABASES").unwrap()),
            ["a", "b", "default"]
        );
        for refused in ["DROP DATABASE default", "DROP DATABASE b"] {
            assert!(ask("b", refused).is_err(), "{refused}");
        }
        ask("default", "DROP DATABASE a").unwrap();
        assert!(of("a").is_err() && !dir.path().join("a").exists());
        assert!(ask("default", "DROP DATABASE a").is_err());
        ask("default", "DROP DATABASE a IF EXISTS").unwrap();
        // The name can be used again, and nothing of the old graph comes back.
        ask("default", "CREATE DATABASE a").unwrap();
        ask("a", "CALL db.createLabel('P')").unwrap();
        assert!(of("a").unwrap().is_empty());
        drop(databases);
        // What an interrupted drop left is not a graph and goes at the start.
        std::fs::rename(dir.path().join("a"), dir.path().join(".dropped-a")).unwrap();
        let databases = server(dir.path());
        assert_eq!(databases.names(), ["b", "default"]);
        assert!(!dir.path().join(".dropped-a").exists());
    }

    #[test]
    fn only_an_admin_with_a_write_grant_on_the_name_creates_or_drops() {
        use brainwire_bolt::auth::{GraphAccess, Principal};
        let dir = tempfile::tempdir().unwrap();
        let databases = server(dir.path());
        let who = |instance_admin, grant: &str, access| {
            AccessContext::Authenticated(Principal {
                id: "someone".into(),
                graphs: [
                    ("default".to_owned(), GraphAccess::Read),
                    (grant.to_owned(), access),
                ]
                .into(),
                instance_admin,
                node_visibility: None,
                visibility_delegate: false,
            })
        };
        let forbidden = Err("Neo.ClientError.Security.Forbidden".to_owned());
        for access in [
            who(false, "bank_*", GraphAccess::Write),
            who(true, "bank_*", GraphAccess::Read),
            who(true, "other_*", GraphAccess::Write),
        ] {
            for query in ["CREATE DATABASE bank_1", "DROP DATABASE bank_1 IF EXISTS"] {
                assert_eq!(run(&databases, &access, "default", query), forbidden);
            }
        }
        let admin = who(true, "bank_*", GraphAccess::Write);
        run(&databases, &admin, "default", "CREATE DATABASE bank_1").unwrap();
        // The grant covers the new graph at once, and a list tells of no graph without one.
        run(&databases, &admin, "bank_1", "CALL db.createLabel('P')").unwrap();
        let list = |access| named(run(&databases, &access, "default", "SHOW DATABASES").unwrap());
        assert_eq!(list(admin), ["bank_1", "default"]);
        assert_eq!(list(who(false, "other", GraphAccess::Read)), ["default"]);
    }

    #[test]
    fn a_graph_in_use_is_not_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let databases = server(dir.path());
        databases.create_online("busy").unwrap();
        let held = databases.get("busy").unwrap();
        let waited = std::thread::scope(|scope| {
            let drop = scope.spawn(|| databases.drop_online("busy"));
            while !databases.bulk_publishing("busy") {
                std::thread::yield_now();
            }
            assert!(databases.get("busy").is_none() && dir.path().join("busy").exists());
            std::mem::drop(held);
            drop.join().unwrap()
        });
        assert_eq!(waited, Ok(true));
        assert!(!dir.path().join("busy").exists());
    }

    #[test]
    fn only_the_statements_themselves_are_taken() {
        let create = |name: &str, lenient| {
            Some(Ok(Ddl::Create {
                name: name.into(),
                lenient,
            }))
        };
        assert_eq!(parse("CREATE DATABASE a"), create("a", false));
        assert_eq!(
            parse(" create  database `a-1` if not exists ; "),
            create("a-1", true)
        );
        assert_eq!(
            parse("DROP DATABASE a IF EXISTS"),
            Some(Ok(Ddl::Drop {
                name: "a".into(),
                lenient: true
            }))
        );
        assert_eq!(parse("SHOW DATABASES"), Some(Ok(Ddl::Show)));
        for other in [
            "CREATE (n:A)",
            "DROP INDEX a",
            "SHOW INDEXES",
            "",
            "RETURN 1",
        ] {
            assert_eq!(parse(other), None, "{other}");
        }
        for bad in [
            "CREATE DATABASE",
            "CREATE DATABASE ../x",
            "CREATE DATABASE .x",
            "CREATE DATABASE a IF EXISTS",
            "DROP DATABASE a IF NOT EXISTS",
            "DROP DATABASE a b",
            "SHOW DATABASES YIELD name",
        ] {
            assert!(matches!(parse(bad), Some(Err(_))), "{bad}");
        }
    }
}
