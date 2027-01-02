//! What a statement does, and its text without the values in it: what a log may keep of it.

use crate::lexer::{tokenize, Tok};

/// Longer statements are not read here: the caller is about to parse them anyway, and a text
/// this long is a list of literals.
pub const MAX_SHAPE_SOURCE: usize = 64 << 10;

/// The kinds of [`shape`], each covering the ones before it: a statement that does several
/// things is the last of them.
const KINDS: [&str; 6] = ["read", "write", "admin", "schema", "database", "acl"];

/// The kind of `query` and its shape: every literal is `?`, lists of literals are `[?]`,
/// comments and spacing are gone; names, parameter names and `null` stay. `None` when it is
/// not Cypher to its last character, or too long.
///
/// The kind comes from the words, not from a parse, so a statement that fails has one too. It
/// may say more than the statement did (a variable called `set`), never less.
pub fn shape(query: &str) -> Option<(&'static str, String)> {
    if query.len() > MAX_SHAPE_SOURCE {
        return None;
    }
    if let Some(shape) = database_ddl(query) {
        return Some(("database", shape));
    }
    let tokens: Vec<_> = tokenize(query).ok()?;
    // A comment nobody closed: the lexer reads on, and the words in it are not names.
    if tokens.windows(2).any(|pair| {
        pair[0].tok == Tok::Slash && pair[1].tok == Tok::Star && pair[0].end == pair[1].start
    }) {
        return None;
    }
    let toks: Vec<&Tok> = tokens.iter().map(|t| &t.tok).collect();
    let mut out = String::new();
    let mut previous = &Tok::Semicolon;
    for token in &tokens {
        if token.tok == Tok::Eof {
            break;
        }
        let text = match &token.tok {
            Tok::Str(_) | Tok::Int(_) | Tok::Float(_) | Tok::MinIntMagnitude => "?",
            Tok::Ident(word)
                if word.eq_ignore_ascii_case("true") || word.eq_ignore_ascii_case("false") =>
            {
                "?"
            }
            _ => &query[token.start..token.end],
        };
        // `[1, 2, 3]` has the shape of `[1]`.
        if text == "?" && out.ends_with("?,") {
            out.pop();
            continue;
        }
        let opens = |tok: &Tok| {
            use Tok::*;
            matches!(
                tok,
                LParen | LBracket | LBrace | Dot | DotDot | Colon | Dollar
            )
        };
        let closes = |tok: &Tok| {
            use Tok::*;
            matches!(
                tok,
                RParen | RBracket | RBrace | Dot | DotDot | Colon | Comma | Semicolon
            )
        };
        if !out.is_empty() && !opens(previous) && !closes(&token.tok) {
            out.push(' ');
        }
        out.push_str(text);
        previous = &token.tok;
    }
    Some((KINDS[rank(&toks)], out))
}

/// `CREATE DATABASE` and `DROP DATABASE` are not Cypher to the lexer: a name may begin with a
/// digit. The name is what the log is for, so a valid one stays.
fn database_ddl(query: &str) -> Option<String> {
    let mut words = query
        .trim()
        .trim_end_matches(';')
        .split_whitespace()
        .map(|word| word.trim_matches('`'));
    let verb = words.next()?.to_ascii_uppercase();
    if !["CREATE", "DROP"].contains(&verb.as_str())
        || !words.next()?.eq_ignore_ascii_case("DATABASE")
    {
        return None;
    }
    let valid = |name: &&str| {
        (1..=128).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    };
    let name = words.next().filter(valid).unwrap_or("?");
    Some(format!("{verb} DATABASE {name}"))
}

fn rank(toks: &[&Tok]) -> usize {
    let (read, write, admin, schema, acl) = (0, 1, 2, 3, 5);
    // A word where a keyword may stand: not a property, a label or a parameter.
    let word = |at: usize| match toks.get(at) {
        Some(Tok::Ident(word))
            if at == 0 || !matches!(toks[at - 1], Tok::Dot | Tok::Colon | Tok::Dollar) =>
        {
            word.to_ascii_uppercase()
        }
        _ => String::new(),
    };
    let mut first = usize::from(["EXPLAIN", "PROFILE"].contains(&word(0).as_str()));
    // `CYPHER strict=true`.
    if word(first) == "CYPHER" {
        first += 4;
    }
    // `CREATE FULLTEXT INDEX`, but not `CREATE (index:Index)`.
    let ddl = || {
        (first + 1..first + 4)
            .map(word)
            .take_while(|word| !word.is_empty())
            .any(|word| word == "INDEX" || word == "CONSTRAINT")
    };
    let mut rank = match word(first).as_str() {
        "DROP" => schema,
        "CREATE" if ddl() => schema,
        _ => read,
    };
    for at in 0..toks.len() {
        rank = rank.max(match word(at).as_str() {
            "CREATE" | "MERGE" | "SET" | "DELETE" | "REMOVE" => write,
            "CALL" => match procedure(&toks[at + 1..]).as_str() {
                // `CALL { ... }`, or the word is a name.
                "" => read,
                "db.setNodeAcl" | "db.setNodeAcls" => acl,
                "db.assertNodeState" => write,
                name if name.starts_with("db.create") || name.starts_with("db.drop") => schema,
                name if reads(name) => read,
                // Also a name nobody knows: a mistyped administrative call is one.
                _ => admin,
            },
            _ => read,
        });
    }
    rank
}

/// The dotted name `toks` begin with, or nothing.
fn procedure(toks: &[&Tok]) -> String {
    let mut name = String::new();
    for pair in toks.chunks(2) {
        let (Tok::Ident(part) | Tok::QuotedIdent(part)) = pair[0] else {
            return String::new();
        };
        name.push_str(part);
        if pair.get(1) != Some(&&Tok::Dot) {
            break;
        }
        name.push('.');
    }
    if name.contains('.') {
        name
    } else {
        String::new()
    }
}

/// The procedures every reader of a graph may call.
fn reads(name: &str) -> bool {
    crate::procnames::is_falkor(&crate::procnames::canonical(name.to_owned()))
        || name.starts_with("graph.")
        || name.starts_with("db.index.")
        || [
            "db.schema",
            "db.indexes",
            "db.showIndexes",
            "db.commitState",
            "db.counts",
            "db.labels",
            "db.relationshipTypes",
            "db.propertyKeys",
            "db.requestStatus",
            "dbms.components",
            "knowledge.rank",
        ]
        .contains(&name)
}

#[cfg(test)]
mod tests {
    use super::shape;

    #[test]
    fn values_are_gone_and_names_stay() {
        for (query, expected) in [
            (
                "MATCH (n:Person {email: 'a@b.c', age: 42}) // secret\n WHERE n.x IN [1, 2.5,3] AND n.ok = true\n RETURN n.name AS name LIMIT 10",
                "MATCH (n:Person {email:?, age:?}) WHERE n.x IN [?] AND n.ok = ? RETURN n.name AS name LIMIT ?",
            ),
            ("RETURN $token, null", "RETURN $token, null"),
            ("RETURN \"it's \\\" tricky\" + 'x'", "RETURN ? + ?"),
            (
                "MATCH (a)-[r:KNOWS*1..3]->(b) RETURN -5",
                "MATCH (a) - [r:KNOWS * ?..?] -> (b) RETURN - ?",
            ),
        ] {
            assert_eq!(shape(query).unwrap().1, expected);
        }
        // Not Cypher to its end: nothing is kept, since what a quote hides is unknown.
        assert_eq!(shape("RETURN 'open secret"), None);
        assert_eq!(shape("RETURN 1 /* the open secret"), None);
        assert_eq!(shape(&" ".repeat(super::MAX_SHAPE_SOURCE + 1)), None);
    }

    #[test]
    fn the_kind_is_the_most_a_statement_does() {
        for (query, kind) in [
            (
                "MATCH (n:Create)-[:SET]->() RETURN n.delete, $merge",
                "read",
            ),
            ("CALL db.labels() YIELD label RETURN label", "read"),
            (
                "CALL ALGO.pagerank('A', 'B') YIELD node RETURN node",
                "read",
            ),
            ("CALL { MATCH (n) RETURN n } RETURN n", "read"),
            ("match (n) set n.x = 1", "write"),
            ("CALL { CREATE (:A) }", "write"),
            ("CREATE (index:Index)", "write"),
            ("CREATE INDEX FOR (n:A) ON (n.x)", "schema"),
            ("CREATE FULLTEXT INDEX i FOR (n:A) ON EACH [n.x]", "schema"),
            ("DROP INDEX i", "schema"),
            ("EXPLAIN CYPHER strict=true DROP INDEX i", "schema"),
            ("CALL db.createLabel('A')", "schema"),
            ("CREATE DATABASE sales", "database"),
            ("drop database `2024-old` IF EXISTS;", "database"),
            ("CALL db.checkpoint('x')", "admin"),
            (
                "CALL dbms.vgraph.setCredential('x', {password: 'p'})",
                "admin",
            ),
            ("MATCH (n) CALL db . `setNodeAcl`(n) SET n.x = 1", "acl"),
        ] {
            assert_eq!(shape(query).unwrap().0, kind, "{query}");
        }
        let named = |query| shape(query).unwrap().1;
        assert_eq!(
            named("drop database `2024-old` IF EXISTS;"),
            "DROP DATABASE 2024-old"
        );
        assert_eq!(named("CREATE DATABASE 'a secret'"), "CREATE DATABASE ?");
    }
}
