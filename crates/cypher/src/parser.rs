//! Recursive descent parser for the supported Cypher (spec 3.1). Turns a
//! token stream from `lexer::tokenize` into the AST in `ast`. Keywords are
//! case-insensitive.
//!
//! ```text
//! query     := [CYPHER strict '=' (true | false)] part (UNION [ALL] part)* [';']
//! part      := clause+
//! clause    := [OPTIONAL] MATCH pattern (',' pattern)* [WHERE expr]
//!            | MERGE pattern (ON (CREATE | MATCH) SET item (',' item)*)*
//!            | CREATE pattern (',' pattern)*
//!            | SET item (',' item)*       item := var '.' key '=' expr | var ['+']= expr | var labels
//!            | REMOVE var '.' key | var labels (',' ...)*
//!            | [DETACH] DELETE expr (',' expr)*
//!            | UNWIND expr AS var
//!            | WITH projection [WHERE expr] | RETURN projection
//!            | CALL name ('.' name)* '(' [expr (',' expr)*] ')' [YIELD name [AS name] (',' ...)* [WHERE expr]]
//!            | CREATE INDEX [name] [IF NOT EXISTS] FOR (v:Label) ON (v.key)
//!            | DROP INDEX name [IF EXISTS] | DROP INDEX ON :Label(key)
//!            | SHOW [ALL | RANGE | FULLTEXT | VECTOR] INDEX[ES] [YIELD ..] [WHERE ..]
//! projection:= [DISTINCT] ('*' | item) (',' item)* [ORDER BY expr [ASC|DESC] (',' ...)*] [SKIP expr] [LIMIT expr]
//! pattern   := [var '='] node (rel node)*
//! node      := '(' [var] (':' label)* [map] ')'
//! rel       := ('-' | '<-') ['[' [var] [':' type ('|' [':'] type)*] ['*' [n] ['..' [m]]] [map] ']'] ('-' | '->')
//! expr      := OR > XOR > AND > NOT > comparison > + - > * / % > ^ > unary > postfix > atom
//! ```
//!
//! Nesting through parentheses, lists, maps and function arguments is capped
//! at [`MAX_NESTING`] levels and every completed expression subtree at
//! [`MAX_EXPR_DEPTH`], so a malicious query cannot recurse the parser (or the
//! derived `Drop`) into a stack overflow; the tokenizer itself never recurses
//! regardless of input length (see `lexer`).

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};

use brainwire_core::value::Value;

use crate::ast::*;
use crate::lexer::{each_token, tokenize_within, Spanned, Tok};
use crate::strict;

mod subquery;
pub use subquery::MAX_SUBQUERY_NESTING;
pub(crate) use subquery::PATH_VAR;

/// Parentheses, lists, maps and function arguments may nest this
/// many levels deep before parsing gives up; see the module docs.
const MAX_NESTING: usize = 64;

/// Bound on the depth of each completed expression subtree. A leaf has depth
/// one; each operator, wrapper and parenthesized group adds one level.
/// This also bounds recursion when the derived `Drop` traverses the AST.
pub const MAX_EXPR_DEPTH: usize = 1024;

/// Upper bound accepted for a variable-length relationship.
pub const MAX_VAR_LENGTH: u32 = 64;

/// `a < b < c` as `a < b AND b < c`, which the index choice and the push-down read, when every
/// middle operand is a name, a constant or a property of a name. Any other middle stays in the
/// chain: written twice at each nesting level it would double the tree every time.
#[inline(never)]
fn split_chain(chain: Expr) -> Expr {
    let plain = |e: &Expr| match e {
        Expr::Var(_) | Expr::Param(_) | Expr::Literal(_) => true,
        Expr::Prop(base, _) => matches!(**base, Expr::Var(_)),
        _ => false,
    };
    let Expr::Chain(first, rest) = chain else {
        return chain;
    };
    if !rest[..rest.len() - 1].iter().all(|(_, e)| plain(e)) {
        return Expr::Chain(first, rest);
    }
    let mut left = *first;
    let mut pairs = vec![];
    for (op, right) in rest {
        pairs.push(Expr::Cmp(Box::new(left), op, Box::new(right.clone())));
        left = right;
    }
    pairs
        .into_iter()
        .reduce(|a, b| Expr::And(Box::new(a), Box::new(b)))
        .expect("a chain has a comparison")
}

/// Joins expressions in their order into a tree as shallow as it can be: a chain of thousands
/// would recurse as deep.
fn join(mut exprs: Vec<Expr>, by: fn(Box<Expr>, Box<Expr>) -> Expr) -> Option<Expr> {
    while exprs.len() > 1 {
        let mut pairs = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut rest = exprs.into_iter();
        while let Some(a) = rest.next() {
            pairs.push(match rest.next() {
                Some(b) => by(Box::new(a), Box::new(b)),
                None => a,
            });
        }
        exprs = pairs;
    }
    exprs.pop()
}

struct ParsedExpr {
    expr: Expr,
    depth: usize,
}

impl ParsedExpr {
    fn leaf(expr: Expr) -> Self {
        Self { expr, depth: 1 }
    }
}

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("{message} (at byte {offset})")]
pub struct ParseError {
    pub message: String,
    pub offset: usize,
}

/// Asked for memory before the parser takes it: how many bytes, and whether the finished query
/// keeps them. `false` stops the parse.
pub(crate) type Room<'r> = &'r mut dyn FnMut(usize, bool) -> bool;

pub(crate) fn ask(
    room: Room<'_>,
    bytes: usize,
    kept: bool,
    offset: usize,
) -> Result<(), ParseError> {
    if room(bytes, kept) {
        return Ok(());
    }
    Err(ParseError {
        message: "the query text needs more memory than there is".into(),
        offset,
    })
}

/// Longest query text by default. Values belong in parameters, which have limits of their own;
/// a text of this length written by hand or by a program is a mistake or an attack.
pub const DEFAULT_TEXT_BYTES: usize = 16 << 20;
static TEXT_BYTES: AtomicUsize = AtomicUsize::new(DEFAULT_TEXT_BYTES);

/// Sets the longest query text this process parses.
pub fn limit_query_text(bytes: usize) {
    TEXT_BYTES.store(bytes, Ordering::Relaxed);
}

/// What the tree and the plan made of it take for one token, at most (`tests/parse_memory.rs`
/// measures them): an entry of a list that has just doubled for most, and nothing for the
/// tokens that only separate or close.
fn token_bytes(tok: &Tok) -> isize {
    match tok {
        Tok::Comma | Tok::RParen | Tok::RBracket | Tok::RBrace => 0,
        Tok::LParen | Tok::Dollar | Tok::Semicolon | Tok::Eof => 0,
        Tok::Dot => 64,
        // The first entry of a map makes room for four, and a key lies beside its value.
        Tok::LBrace => 448,
        Tok::Colon => -224,
        // A comparison is planned from copies of both sides.
        Tok::Eq | Tok::Ne | Tok::Lt | Tok::Le | Tok::Gt | Tok::Ge => 320,
        _ => 224,
    }
}
fn tree_bytes(tokens: impl Iterator<Item = isize>, query: &str) -> usize {
    usize::try_from(tokens.sum::<isize>()).unwrap_or(0) + 2 * query.len()
}
/// What the plan takes on top of that for each clause, each node of a pattern and each column,
/// and for each part of a UNION and each subquery.
const CLAUSE_BYTES: usize = 1280;
const NODE_BYTES: usize = 1536;
const COLUMN_BYTES: usize = 320;
const PART_BYTES: usize = 3 << 10;

/// Parses one Cypher query into a [`Query`]. Never panics: any input that is
/// not valid comes back as `Err` with the byte offset where parsing stopped.
pub fn parse(query: &str) -> Result<Query, ParseError> {
    parse_within(query, &mut |_, _| true)
}

/// [`parse`] that asks `room` before it takes memory: a text makes a tree of up to some 200 times
/// its length.
pub(crate) fn parse_within(query: &str, room: Room<'_>) -> Result<Query, ParseError> {
    check_length(query)?;
    let toks = tokenize_within(query, room)?;
    let tree = tree_bytes(toks.iter().map(|token| token_bytes(&token.tok)), query);
    ask(room, tree, true, 0)?;
    let mut p = Parser {
        room,
        src: query,
        toks,
        pos: 0,
        depth: 0,
        alts: None,
        subqueries: 0,
        deepest: 0,
        strict: None,
    };
    p.parse_options();
    let Query { clauses, unions } = p.parse_union()?;
    if p.check(&Tok::Semicolon) {
        p.advance();
    }
    if !p.is_eof() {
        return Err(p.error_here("unexpected token after the query"));
    }
    if matches!(&p.toks[0].tok, Tok::Ident(name) if name.eq_ignore_ascii_case("SHOW"))
        && (!unions.is_empty()
            || clauses.len() > 2
            || (clauses.len() == 2 && !matches!(&clauses[1], Clause::Return(_))))
    {
        return Err(p.error_at(
            0,
            "SHOW INDEXES cannot be combined with other query clauses",
        ));
    }
    let query = Query { clauses, unions };
    if p.strict.is_some() {
        // The names in scope, borrowed from the tree while they are looked at.
        ask(p.room, 64 * p.toks.len(), false, 0)?;
        strict::scopes(&query)?;
    }
    Ok(query)
}

/// The least that [`parse_within`] will ask for: what the finished query keeps, and what its
/// tokens take meanwhile. Reads the text without keeping any of it.
pub(crate) fn weigh(query: &str) -> Result<(usize, usize), ParseError> {
    check_length(query)?;
    let (mut tokens, mut tree) = (0usize, 0);
    each_token(query, |token| {
        tokens += 1;
        tree += token_bytes(token);
    })?;
    let list = tokens.next_power_of_two() * std::mem::size_of::<Spanned>();
    Ok((tree_bytes(std::iter::once(tree), query), list + query.len()))
}

fn check_length(query: &str) -> Result<(), ParseError> {
    let longest = TEXT_BYTES.load(Ordering::Relaxed);
    if query.len() > longest {
        return Err(ParseError {
            message: format!(
                "the query text has {} bytes and may have {longest} \
                 (server.max_query_text): send the values as parameters",
                query.len()
            ),
            offset: 0,
        });
    }
    Ok(())
}

/// Label alternatives, as `(variable, labels)`.
type Alternatives = Vec<(String, Vec<String>)>;

struct Parser<'a> {
    room: Room<'a>,
    src: &'a str,
    toks: Vec<Spanned>,
    pos: usize,
    /// Bracket-only nesting depth (parens/list/map/function args), capped at
    /// `MAX_NESTING`. Bounds the parser's own recursion.
    depth: usize,
    /// Inside the patterns of a MATCH or a pattern comprehension: label alternatives `(n:A|B)`
    /// met so far. `None` elsewhere, where they are refused.
    alts: Option<Alternatives>,
    /// Subqueries open at the cursor.
    subqueries: usize,
    /// Depth of the deepest expression a clause or a pattern held so far: what a subquery
    /// adds to the depth of the expression around it.
    deepest: usize,
    /// `CYPHER strict=true`: the places of the patterns written without `exists()`.
    strict: Option<HashSet<usize>>,
}

impl<'a> Parser<'a> {
    // -- token cursor -----------------------------------------------------

    fn peek(&self) -> &Tok {
        &self.toks[self.pos].tok
    }

    fn peek_at(&self, ahead: usize) -> Option<&Tok> {
        self.toks.get(self.pos + ahead).map(|s| &s.tok)
    }

    fn current_span(&self) -> (usize, usize) {
        let s = &self.toks[self.pos];
        (s.start, s.end)
    }

    /// End offset of the token just consumed; used to capture a return
    /// item's source text once its expression has been parsed.
    fn prev_span_end(&self) -> usize {
        if self.pos == 0 {
            0
        } else {
            self.toks[self.pos - 1].end
        }
    }

    fn is_eof(&self) -> bool {
        matches!(self.peek(), Tok::Eof)
    }

    fn advance(&mut self) {
        if self.pos + 1 < self.toks.len() {
            self.pos += 1;
        }
    }

    fn check(&self, want: &Tok) -> bool {
        self.peek() == want
    }

    fn check_keyword(&self, kw: &str) -> bool {
        matches!(self.peek(), Tok::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn keyword_at(&self, ahead: usize, kw: &str) -> bool {
        matches!(self.peek_at(ahead), Some(Tok::Ident(s)) if s.eq_ignore_ascii_case(kw))
    }

    fn eat_keyword(&mut self, kw: &str) -> bool {
        let found = self.check_keyword(kw);
        if found {
            self.advance();
        }
        found
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<(), ParseError> {
        if self.eat_keyword(kw) {
            Ok(())
        } else {
            Err(self.error_here(format!("expected {kw}")))
        }
    }

    fn error_here(&self, message: impl Into<String>) -> ParseError {
        ParseError {
            message: message.into(),
            offset: self.current_span().0,
        }
    }

    fn error_at(&self, offset: usize, message: impl Into<String>) -> ParseError {
        ParseError {
            message: message.into(),
            offset,
        }
    }

    fn expect(&mut self, want: Tok, what: &str) -> Result<(), ParseError> {
        if self.peek() == &want {
            self.advance();
            Ok(())
        } else {
            let found = tok_desc(self.peek());
            Err(self.error_here(format!("expected {what}, found {found}")))
        }
    }

    fn expect_ident(&mut self, what: &str) -> Result<String, ParseError> {
        match self.peek().clone() {
            Tok::Ident(s) | Tok::QuotedIdent(s) => {
                self.advance();
                Ok(s)
            }
            other => {
                let found = tok_desc(&other);
                Err(self.error_here(format!("expected {what}, found {found}")))
            }
        }
    }

    /// Runs `f` one nesting level deeper, failing before recursing further
    /// once [`MAX_NESTING`] levels are already open. Always restores the
    /// depth counter afterwards, whether `f` succeeded or not.
    fn with_nesting<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, ParseError>,
    ) -> Result<T, ParseError> {
        if self.depth >= MAX_NESTING {
            return Err(self.error_here("nested deeper than 64 levels"));
        }
        self.depth += 1;
        let result = f(self);
        self.depth -= 1;
        result
    }

    fn checked_depth(&self, child_depth: usize, offset: usize) -> Result<usize, ParseError> {
        if child_depth >= MAX_EXPR_DEPTH {
            return Err(self.error_at(
                offset,
                format!("expression nested deeper than {MAX_EXPR_DEPTH} levels"),
            ));
        }
        Ok(child_depth + 1)
    }

    fn wrap(
        &self,
        children: &[usize],
        offset: usize,
        expr: Expr,
    ) -> Result<ParsedExpr, ParseError> {
        let depth = self.checked_depth(children.iter().copied().max().unwrap_or(0), offset)?;
        Ok(ParsedExpr { expr, depth })
    }

    /// Takes `CYPHER strict=true` or `=false` from before the first clause; anything else is left
    /// for the clauses to refuse.
    fn parse_options(&mut self) {
        let strict = self.check_keyword("CYPHER")
            && self.keyword_at(1, "strict")
            && self.peek_at(2) == Some(&Tok::Eq);
        if strict && (self.keyword_at(3, "true") || self.keyword_at(3, "false")) {
            self.strict = self.keyword_at(3, "true").then(HashSet::new);
            self.toks.drain(..4);
        }
    }

    /// `e` checked by `name`, a function of [`strict`], each time it is evaluated.
    fn guard(&mut self, name: &str, e: Expr) -> Result<Expr, ParseError> {
        let passes = match &e {
            Expr::Literal(Value::Int(_)) => true,
            Expr::Literal(Value::Null) => name != strict::NOT_NULL,
            Expr::Literal(_) => name != strict::INTEGER,
            _ => false,
        };
        if self.strict.is_none() || passes {
            return Ok(e);
        }
        let at = self.current_span().0;
        ask(self.room, 256, true, at)?;
        Ok(Expr::Call {
            name: name.into(),
            distinct: false,
            args: vec![e],
        })
    }

    /// The values a written pattern gives to properties. An id is a text wherever it comes from.
    fn guard_pattern(&mut self, mut pattern: Pattern, merge: bool) -> Result<Pattern, ParseError> {
        if self.strict.is_none() {
            return Ok(pattern);
        }
        let (rels, nodes): (Vec<_>, Vec<_>) = pattern
            .hops
            .iter_mut()
            .map(|(rel, node)| (rel, node))
            .unzip();
        let nodes = std::iter::once(&mut pattern.start).chain(nodes);
        let props = nodes.flat_map(|node| node.props.iter_mut().map(|prop| (prop, false)));
        let rels = rels
            .into_iter()
            .flat_map(|rel| rel.props.iter_mut().map(|prop| (prop, merge)));
        for ((_, value), not_null) in props.chain(rels).filter(|((key, _), _)| key != "entity_id") {
            let mut e = std::mem::replace(value, Expr::CountStar);
            e = self.guard(strict::PROPERTY, e)?;
            if not_null {
                e = self.guard(strict::NOT_NULL, e)?;
            }
            *value = e;
        }
        Ok(pattern)
    }

    // -- clauses ------------------------------------------------------------

    fn parse_union(&mut self) -> Result<Query, ParseError> {
        let clauses = self.parse_part()?;
        let mut unions = Vec::new();
        while self.eat_keyword("UNION") {
            let all = self.eat_keyword("ALL");
            unions.push((all, self.parse_part()?));
        }
        Ok(Query { clauses, unions })
    }

    fn parse_part(&mut self) -> Result<Vec<Clause>, ParseError> {
        let at = self.current_span().0;
        ask(self.room, PART_BYTES, true, at)?;
        let mut clauses = Vec::new();
        while !self.is_eof()
            && !self.check(&Tok::Semicolon)
            && !self.check_keyword("UNION")
            && !(self.subqueries > 0 && self.check(&Tok::RBrace))
        {
            ask(self.room, CLAUSE_BYTES, true, at)?;
            clauses.push(self.parse_clause()?);
        }
        if clauses.is_empty() {
            return Err(self.error_here("empty query"));
        }
        Ok(clauses)
    }

    fn parse_clause(&mut self) -> Result<Clause, ParseError> {
        let kw = match self.peek() {
            Tok::Ident(s) => s.clone(),
            _ => return Err(self.error_here(EXPECTED_CLAUSE)),
        };
        match kw.to_ascii_uppercase().as_str() {
            "MATCH" => self.parse_match(false),
            "OPTIONAL" => {
                self.advance();
                if !self.check_keyword("MATCH") {
                    return Err(self.error_here("expected MATCH after OPTIONAL"));
                }
                self.parse_match(true)
            }
            "MERGE" => self.parse_merge(),
            "CREATE" if self.keyword_at(1, "INDEX") => self.parse_create_index(),
            "CREATE" if self.keyword_at(1, "FULLTEXT") && self.keyword_at(2, "INDEX") => {
                self.parse_create_fulltext_index()
            }
            "CREATE" if self.keyword_at(1, "VECTOR") && self.keyword_at(2, "INDEX") => {
                self.parse_create_vector_index()
            }
            "CREATE" => self.parse_create(),
            "DROP" if self.keyword_at(1, "VECTOR") && self.keyword_at(2, "INDEX") => {
                self.parse_drop_vector_index()
            }
            "DROP" => self.parse_drop_index(),
            "SET" => {
                self.advance();
                Ok(Clause::Set(self.parse_set_items()?))
            }
            "REMOVE" => self.parse_remove(),
            "DETACH" => {
                self.advance();
                if !self.check_keyword("DELETE") {
                    return Err(self.error_here("expected DELETE after DETACH"));
                }
                self.parse_delete(true)
            }
            "DELETE" => self.parse_delete(false),
            "UNWIND" => self.parse_unwind(),
            "WITH" => {
                self.advance();
                Ok(Clause::With(self.parse_projection(true)?))
            }
            "RETURN" => {
                self.advance();
                Ok(Clause::Return(self.parse_projection(false)?))
            }
            "CALL" => self.parse_call(),
            "SHOW" => self.parse_show(),
            "FOREACH" => self.parse_foreach(),
            "LOAD" | "USE" | "EXPLAIN" | "PROFILE" => {
                Err(self.error_here(format!("not supported yet: {}", kw.to_ascii_uppercase())))
            }
            _ => Err(self.error_here(EXPECTED_CLAUSE)),
        }
    }

    fn parse_match(&mut self, optional: bool) -> Result<Clause, ParseError> {
        self.advance(); // MATCH
        self.parse_match_body(optional)
    }

    /// `pattern [, pattern] [WHERE expr]`.
    fn parse_match_body(&mut self, optional: bool) -> Result<Clause, ParseError> {
        let (patterns, alts) = self.with_alternatives(Self::parse_patterns)?;
        let where_ = self.parse_labelled_where(alts)?;
        Ok(Clause::Match {
            optional,
            patterns,
            where_,
        })
    }

    /// What `patterns` parses, and the label alternatives it met.
    fn with_alternatives<T>(
        &mut self,
        patterns: impl FnOnce(&mut Self) -> Result<T, ParseError>,
    ) -> Result<(T, Alternatives), ParseError> {
        // A subquery inside a property map has alternatives of its own.
        let outer = self.alts.replace(vec![]);
        let patterns = patterns(self);
        let alts = std::mem::replace(&mut self.alts, outer).unwrap_or_default();
        Ok((patterns?, alts))
    }

    /// `[WHERE expr]` after the patterns that `alts` are of.
    fn parse_labelled_where(&mut self, alts: Alternatives) -> Result<Option<Expr>, ParseError> {
        let where_ = if self.eat_keyword("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        // `(n:A|B)` is `(n) WHERE n:A OR n:B`; a node has one label, so this is exact.
        let mut conjuncts = vec![];
        for (var, labels) in alts.into_iter().rev() {
            // The tree and the plan name the variable once for each.
            ask(self.room, 2 * var.len() * labels.len(), true, 0)?;
            let labels = labels
                .into_iter()
                .map(|l| Expr::HasLabels(Box::new(Expr::Var(var.clone())), vec![l]))
                .collect();
            conjuncts.extend(join(labels, Expr::Or));
        }
        conjuncts.extend(where_);
        Ok(join(conjuncts, Expr::And))
    }

    fn parse_patterns(&mut self) -> Result<Vec<Pattern>, ParseError> {
        let (mut patterns, mut hops) = (vec![], 0);
        loop {
            let at = self.current_span().0;
            let pattern = self.parse_pattern()?;
            // Each hop's step in the plan names the hops of the clause before it.
            let before = hops * hops;
            hops += pattern.hops.len();
            let steps = (1 + pattern.hops.len()) * NODE_BYTES + 4 * (hops * hops - before);
            ask(self.room, steps, true, at)?;
            patterns.push(pattern);
            if !self.check(&Tok::Comma) {
                return Ok(patterns);
            }
            self.advance();
        }
    }

    fn parse_call(&mut self) -> Result<Clause, ParseError> {
        let first = self.pos == 0;
        self.advance();
        if matches!(self.peek(), Tok::LBrace | Tok::LParen) {
            return self.parse_call_subquery();
        }
        let mut parts = vec![self.expect_ident("a procedure name")?];
        while self.check(&Tok::Dot) {
            self.advance();
            parts.push(self.expect_ident("a procedure name segment")?);
        }
        let name = crate::procnames::canonical(parts.join("."));
        let mut args = vec![];
        let written = self.check(&Tok::LParen);
        if written {
            self.advance();
            if !self.check(&Tok::RParen) {
                loop {
                    args.push(self.parse_expr()?);
                    if !self.check(&Tok::Comma) {
                        break;
                    }
                    self.advance();
                }
            }
            self.expect(Tok::RParen, "')'")?;
        }
        let (yields, where_) = if self.check_keyword("YIELD") && self.peek_at(1) == Some(&Tok::Star)
        {
            // Every column, which is what a call on its own answers.
            self.advance();
            self.advance();
            if !self.is_eof() && !self.check(&Tok::Semicolon) {
                return Err(self.error_here("YIELD * must end the query: name the fields instead"));
            }
            (vec![], None)
        } else {
            self.parse_yield()?
        };
        let implicit = crate::procnames::arguments(&name).filter(|a| !written && !a.is_empty());
        if let Some(implicit) = implicit {
            if !first || !(self.is_eof() || self.check(&Tok::Semicolon)) {
                return Err(self.error_here(format!(
                    "CALL {name} takes arguments: only a call on its own reads them from the parameters"
                )));
            }
            args.extend(implicit.iter().map(|(arg, _)| Expr::Param(arg.to_string())));
        }
        Ok(Clause::Call {
            name,
            args,
            yields,
            where_,
        })
    }

    fn parse_yield(&mut self) -> Result<(Vec<YieldItem>, Option<Expr>), ParseError> {
        let mut yields = vec![];
        let mut where_ = None;
        if self.eat_keyword("YIELD") {
            loop {
                let field = self.expect_ident("a YIELD field")?;
                let alias = if self.eat_keyword("AS") {
                    self.expect_ident("a YIELD alias")?
                } else {
                    field.clone()
                };
                yields.push(YieldItem { field, alias });
                if !self.check(&Tok::Comma) {
                    break;
                }
                self.advance();
            }
            if self.eat_keyword("WHERE") {
                where_ = Some(self.parse_expr()?);
            }
        }
        Ok((yields, where_))
    }

    /// `SHOW [ALL | RANGE | FULLTEXT | VECTOR] INDEX[ES] [YIELD ..] [WHERE ..] [RETURN ..]`, and
    /// the same with `[ALL] CONSTRAINT[S]`.
    fn parse_show(&mut self) -> Result<Clause, ParseError> {
        if self.pos != 0 {
            return Err(self.error_here("SHOW must be a standalone query"));
        }
        self.advance(); // SHOW
        let kind = ["ALL", "RANGE", "FULLTEXT", "VECTOR"]
            .into_iter()
            .find(|kind| self.eat_keyword(kind));
        let constraints = kind.is_none_or(|kind| kind == "ALL")
            && (self.eat_keyword("CONSTRAINT") || self.eat_keyword("CONSTRAINTS"));
        let (name, columns) = if constraints {
            ("db.showConstraints", crate::procnames::SHOW_CONSTRAINTS)
        } else {
            if !self.eat_keyword("INDEX") {
                self.expect_keyword("INDEXES")?;
            }
            ("db.showIndexes", crate::procnames::SHOW_INDEXES)
        };
        let every = || -> Vec<YieldItem> {
            let item = |field: &&str| YieldItem {
                field: field.to_string(),
                alias: field.to_string(),
            };
            columns.iter().map(item).collect()
        };
        let (mut yields, mut where_);
        if self.check_keyword("YIELD") && self.peek_at(1) == Some(&Tok::Star) {
            self.advance();
            self.advance();
            (yields, where_) = (every(), None);
        } else {
            (yields, where_) = self.parse_yield()?;
        }
        if where_.is_none() && self.eat_keyword("WHERE") {
            where_ = Some(self.parse_expr()?);
        }
        let more = !yields.is_empty() && self.check_keyword("RETURN");
        if yields.is_empty() {
            yields = every();
        }
        if !self.is_eof() && !self.check(&Tok::Semicolon) && !more {
            return Err(self.error_here("SHOW takes YIELD, WHERE and, after YIELD, RETURN"));
        }
        Ok(Clause::Call {
            name: name.into(),
            args: kind
                .filter(|kind| *kind != "ALL")
                .map(|kind| Expr::Literal(Value::Str(kind.into())))
                .into_iter()
                .collect(),
            yields,
            where_,
        })
    }

    fn parse_merge(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // MERGE
        let pattern = self.parse_pattern()?;
        let pattern = self.guard_pattern(pattern, true)?;
        let (mut on_create, mut on_match) = (vec![], vec![]);
        while self.check_keyword("ON") {
            self.advance();
            let create = if self.eat_keyword("CREATE") {
                true
            } else if self.eat_keyword("MATCH") {
                false
            } else {
                return Err(self.error_here("expected CREATE or MATCH after ON"));
            };
            self.expect_keyword("SET")?;
            let items = self.parse_set_items()?;
            if create {
                on_create.extend(items);
            } else {
                on_match.extend(items);
            }
        }
        Ok(Clause::Merge {
            pattern,
            on_create,
            on_match,
        })
    }

    fn parse_create(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // CREATE
        let patterns = self.parse_patterns()?.into_iter();
        let guarded = patterns.map(|pattern| self.guard_pattern(pattern, false));
        Ok(Clause::Create(guarded.collect::<Result<_, _>>()?))
    }

    /// `CREATE INDEX [name] [IF NOT EXISTS] FOR (v:Label) ON (v.key)` or the
    /// legacy `CREATE INDEX ON :Label(key)`, as `CALL db.createIndex(label, key, name)`.
    fn parse_create_index(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // CREATE
        self.advance(); // INDEX
        let mut if_not_exists = false;
        let mut relationship = false;
        let (label, key, name) = if self.eat_keyword("ON") {
            let (label, key) = self.parse_legacy_index_target()?;
            (label, key, None)
        } else {
            let name = if !self.check_keyword("FOR") && !self.check_keyword("IF") {
                Some(self.expect_ident("an index name")?)
            } else {
                None
            };
            if self.eat_keyword("IF") {
                self.expect_keyword("NOT")?;
                self.expect_keyword("EXISTS")?;
                if_not_exists = true;
            }
            self.expect_keyword("FOR")?;
            self.expect(Tok::LParen, "'('")?;
            let (var, label) = if self.check(&Tok::RParen) {
                self.advance();
                relationship = true;
                self.expect(Tok::Minus, "'-'")?;
                self.expect(Tok::LBracket, "'['")?;
                let var = self.expect_ident("a variable")?;
                self.expect(Tok::Colon, "':'")?;
                let label = self.expect_ident("a relationship type")?;
                self.expect(Tok::RBracket, "']'")?;
                self.expect(Tok::Minus, "'-'")?;
                self.expect(Tok::LParen, "'('")?;
                self.expect(Tok::RParen, "')'")?;
                (var, label)
            } else {
                let var = self.expect_ident("a variable")?;
                self.expect(Tok::Colon, "':'")?;
                let label = self.expect_ident("a label")?;
                self.expect(Tok::RParen, "')'")?;
                (var, label)
            };
            self.expect_keyword("ON")?;
            self.expect(Tok::LParen, "'('")?;
            let owner = self.expect_ident("a variable")?;
            if owner != var {
                return Err(self.error_here("index property must belong to the pattern variable"));
            }
            self.expect(Tok::Dot, "'.'")?;
            let key = self.expect_ident("a property key")?;
            if self.check(&Tok::Comma) {
                return Err(self.error_here("not supported yet: composite indexes"));
            }
            self.expect(Tok::RParen, "')'")?;
            (label, key, name)
        };
        if self.check_keyword("OPTIONS") {
            return Err(self.error_here("not supported yet: index OPTIONS"));
        }
        let text = |value: String| Expr::Literal(Value::Str(value));
        let mut args = vec![
            text(label),
            text(key),
            name.map(text).unwrap_or(Expr::Literal(Value::Null)),
            Expr::Literal(Value::Bool(if_not_exists)),
        ];
        if relationship {
            args.push(Expr::Literal(Value::Bool(true)));
        }
        Ok(Clause::Call {
            name: "db.createIndex".into(),
            args,
            yields: vec![],
            where_: None,
        })
    }

    /// `CREATE FULLTEXT INDEX name [IF NOT EXISTS] FOR (v:Label) ON EACH [v.a, ...]
    /// [OPTIONS {...}]`, as `CALL db.createFulltextIndex(name, label, [fields],
    /// options_or_null, if_not_exists)`. The procedure validates the options.
    fn parse_create_fulltext_index(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // CREATE
        self.advance(); // FULLTEXT
        self.advance(); // INDEX
        let name = self.expect_ident("an index name")?;
        let mut if_not_exists = false;
        if self.eat_keyword("IF") {
            self.expect_keyword("NOT")?;
            self.expect_keyword("EXISTS")?;
            if_not_exists = true;
        }
        self.expect_keyword("FOR")?;
        self.expect(Tok::LParen, "'('")?;
        let relationship = || "full-text indexes on relationships are not supported";
        if self.check(&Tok::RParen) {
            return Err(self.error_here(relationship()));
        }
        let var = self.expect_ident("a variable")?;
        if !self.check(&Tok::Colon) {
            return Err(match self.peek() {
                Tok::RParen => self.error_here(relationship()),
                _ => self.error_here(format!("expected ':', found {}", tok_desc(self.peek()))),
            });
        }
        self.advance();
        let label = self.expect_ident("a label")?;
        if self.check(&Tok::Pipe) || self.check(&Tok::Colon) {
            return Err(self.error_here("full-text indexes on several labels are not supported"));
        }
        self.expect(Tok::RParen, "')'")?;
        self.expect_keyword("ON")?;
        self.expect_keyword("EACH")?;
        self.expect(Tok::LBracket, "'['")?;
        let mut fields = Vec::new();
        loop {
            let owner = self.expect_ident("a variable")?;
            if owner != var {
                return Err(self.error_here("index property must belong to the pattern variable"));
            }
            self.expect(Tok::Dot, "'.'")?;
            fields.push(Expr::Literal(Value::Str(
                self.expect_ident("a property key")?,
            )));
            if !self.check(&Tok::Comma) {
                break;
            }
            self.advance();
        }
        self.expect(Tok::RBracket, "']'")?;
        let options = if self.eat_keyword("OPTIONS") {
            self.parse_expr()?
        } else {
            Expr::Literal(Value::Null)
        };
        Ok(Clause::Call {
            name: "db.createFulltextIndex".into(),
            args: vec![
                Expr::Literal(Value::Str(name)),
                Expr::Literal(Value::Str(label)),
                Expr::List(fields),
                options,
                Expr::Literal(Value::Bool(if_not_exists)),
            ],
            yields: vec![],
            where_: None,
        })
    }

    /// Neo4j's and FalkorDB's `CREATE VECTOR INDEX [name] [IF NOT EXISTS] FOR (v:Label)
    /// ON (v.key) OPTIONS {...}`, as `CALL db.createVectorIndex(name_or_empty, label, key,
    /// options_or_null, if_not_exists)`. The procedure validates the options.
    fn parse_create_vector_index(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // CREATE
        self.advance(); // VECTOR
        self.advance(); // INDEX
        let name = if self.check_keyword("FOR") || self.check_keyword("IF") {
            String::new()
        } else {
            self.expect_ident("an index name")?
        };
        let mut if_not_exists = false;
        if self.eat_keyword("IF") {
            self.expect_keyword("NOT")?;
            self.expect_keyword("EXISTS")?;
            if_not_exists = true;
        }
        let (label, key) = self.parse_vector_index_target()?;
        let options = if self.eat_keyword("OPTIONS") {
            self.parse_expr()?
        } else {
            Expr::Literal(Value::Null)
        };
        Ok(Clause::Call {
            name: "db.createVectorIndex".into(),
            args: vec![
                Expr::Literal(Value::Str(name)),
                Expr::Literal(Value::Str(label)),
                Expr::Literal(Value::Str(key)),
                options,
                Expr::Literal(Value::Bool(if_not_exists)),
            ],
            yields: vec![],
            where_: None,
        })
    }

    /// FalkorDB's `DROP VECTOR INDEX FOR (v:Label) ON (v.key)`, as
    /// `CALL db.dropIndex(label, key, true)`.
    fn parse_drop_vector_index(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // DROP
        self.advance(); // VECTOR
        self.advance(); // INDEX
        let (label, key) = self.parse_vector_index_target()?;
        Ok(Clause::Call {
            name: "db.dropIndex".into(),
            args: vec![
                Expr::Literal(Value::Str(label)),
                Expr::Literal(Value::Str(key)),
                Expr::Literal(Value::Bool(true)),
            ],
            yields: vec![],
            where_: None,
        })
    }

    /// `FOR (v:Label) ON (v.key)`.
    fn parse_vector_index_target(&mut self) -> Result<(String, String), ParseError> {
        let relationship = "vector indexes on relationships are not supported";
        self.expect_keyword("FOR")?;
        self.expect(Tok::LParen, "'('")?;
        if self.check(&Tok::RParen) {
            return Err(self.error_here(relationship));
        }
        let var = self.expect_ident("a variable")?;
        if self.check(&Tok::RParen) {
            return Err(self.error_here(relationship));
        }
        self.expect(Tok::Colon, "':'")?;
        let label = self.expect_ident("a label")?;
        if self.check(&Tok::Pipe) || self.check(&Tok::Colon) {
            return Err(self.error_here("vector indexes on several labels are not supported"));
        }
        self.expect(Tok::RParen, "')'")?;
        self.expect_keyword("ON")?;
        self.expect(Tok::LParen, "'('")?;
        if self.expect_ident("a variable")? != var {
            return Err(self.error_here("index property must belong to the pattern variable"));
        }
        self.expect(Tok::Dot, "'.'")?;
        let key = self.expect_ident("a property key")?;
        if self.check(&Tok::Comma) {
            return Err(self.error_here("a vector index covers one property"));
        }
        self.expect(Tok::RParen, "')'")?;
        Ok((label, key))
    }

    fn parse_legacy_index_target(&mut self) -> Result<(String, String), ParseError> {
        self.expect(Tok::Colon, "':'")?;
        let label = self.expect_ident("a label")?;
        self.expect(Tok::LParen, "'('")?;
        let key = self.expect_ident("a property key")?;
        self.expect(Tok::RParen, "')'")?;
        Ok((label, key))
    }

    /// `DROP INDEX name [IF EXISTS]` or `DROP INDEX ON :Label(key)`, as `CALL db.dropIndex`.
    fn parse_drop_index(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // DROP
        if !self.eat_keyword("INDEX") {
            return Err(self.error_here("not supported yet: DROP other than DROP INDEX"));
        }
        let text = |value: String| Expr::Literal(Value::Str(value));
        let args = if self.eat_keyword("ON") {
            let (label, key) = self.parse_legacy_index_target()?;
            vec![text(label), text(key)]
        } else {
            let name = self.expect_ident("an index name")?;
            let if_exists = self.eat_keyword("IF");
            if if_exists {
                self.expect_keyword("EXISTS")?;
            }
            vec![text(name), Expr::Literal(Value::Bool(if_exists))]
        };
        Ok(Clause::Call {
            name: "db.dropIndex".into(),
            args,
            yields: vec![],
            where_: None,
        })
    }

    fn parse_set_items(&mut self) -> Result<Vec<SetItem>, ParseError> {
        let mut items = vec![self.parse_set_item()?];
        while self.check(&Tok::Comma) {
            self.advance();
            items.push(self.parse_set_item()?);
        }
        Ok(items)
    }

    fn parse_set_item(&mut self) -> Result<SetItem, ParseError> {
        // `SET (n).name = 1` names the same variable.
        let parens = self.check(&Tok::LParen);
        if parens {
            self.advance();
        }
        let var = self.expect_ident("a variable")?;
        if parens {
            self.expect(Tok::RParen, "')'")?;
        }
        match self.peek() {
            Tok::Dot => {
                self.advance();
                let prop = self.expect_ident("a property key")?;
                self.expect(Tok::Eq, "'='")?;
                let value = self.parse_expr()?;
                let value = self.guard(strict::PROPERTY, value)?;
                Ok(SetItem::Prop { var, prop, value })
            }
            Tok::Eq => {
                self.advance();
                let value = self.parse_expr()?;
                let value = self.guard(strict::PROPERTIES, value)?;
                Ok(SetItem::Replace { var, value })
            }
            Tok::PlusEq => {
                self.advance();
                let value = self.parse_expr()?;
                let value = self.guard(strict::PROPERTIES, value)?;
                Ok(SetItem::Merge { var, value })
            }
            Tok::Colon => Ok(SetItem::Labels {
                var,
                labels: self.parse_labels()?,
            }),
            other => {
                let found = tok_desc(other);
                Err(self.error_here(format!("expected '.', '=', '+=' or a label, found {found}")))
            }
        }
    }

    fn parse_labels(&mut self) -> Result<Vec<String>, ParseError> {
        let mut labels = vec![];
        while self.check(&Tok::Colon) {
            self.advance();
            labels.push(self.expect_ident("a label")?);
        }
        Ok(labels)
    }

    fn parse_remove(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // REMOVE
        let mut items = vec![];
        loop {
            let var = self.expect_ident("a variable")?;
            if self.check(&Tok::Colon) {
                items.push(SetItem::Labels {
                    var,
                    labels: self.parse_labels()?,
                });
            } else {
                self.expect(Tok::Dot, "'.'")?;
                let prop = self.expect_ident("a property key")?;
                items.push(SetItem::Prop {
                    var,
                    prop,
                    value: Expr::Literal(Value::Null),
                });
            }
            if !self.check(&Tok::Comma) {
                break;
            }
            self.advance();
        }
        Ok(Clause::Remove(items))
    }

    fn parse_delete(&mut self, detach: bool) -> Result<Clause, ParseError> {
        self.advance(); // DELETE
        let mut targets = vec![self.parse_expr()?];
        while self.check(&Tok::Comma) {
            self.advance();
            targets.push(self.parse_expr()?);
        }
        Ok(Clause::Delete { detach, targets })
    }

    fn parse_unwind(&mut self) -> Result<Clause, ParseError> {
        self.advance(); // UNWIND
        let expr = self.parse_expr()?;
        if !self.eat_keyword("AS") {
            return Err(self.error_here("expected AS"));
        }
        let var = self.expect_ident("a variable")?;
        Ok(Clause::Unwind { expr, var })
    }

    fn parse_projection(&mut self, with: bool) -> Result<Projection, ParseError> {
        let start = self.current_span().0;
        let distinct = self.eat_keyword("DISTINCT");
        let mut star = false;
        let mut items = vec![];
        if self.check(&Tok::Star) {
            self.advance();
            star = true;
            while self.check(&Tok::Comma) {
                self.advance();
                items.push(self.parse_return_item()?);
            }
        } else {
            items.push(self.parse_return_item()?);
            while self.check(&Tok::Comma) {
                self.advance();
                items.push(self.parse_return_item()?);
            }
        }
        let mut order = Vec::new();
        if self.eat_keyword("ORDER") {
            self.expect_keyword("BY")?;
            loop {
                let expr = self.parse_expr()?;
                let descending = if self.eat_keyword("DESC") || self.eat_keyword("DESCENDING") {
                    true
                } else {
                    let _ = self.eat_keyword("ASC") || self.eat_keyword("ASCENDING");
                    false
                };
                order.push(SortItem { expr, descending });
                if !self.check(&Tok::Comma) {
                    break;
                }
                self.advance();
            }
        }
        let skip = if self.eat_keyword("SKIP") || self.eat_keyword("OFFSET") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let limit = if self.eat_keyword("LIMIT") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        if self.check_keyword("ORDER") || self.check_keyword("SKIP") {
            return Err(self.error_here("ORDER BY and SKIP must come before LIMIT"));
        }
        let where_ = if with && self.eat_keyword("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let projection = Projection {
            distinct,
            star,
            items,
            order,
            skip,
            limit,
            where_,
        };
        if let Some(bare) = &self.strict {
            strict::projection(&projection, bare, start)?;
        }
        Ok(projection)
    }

    fn parse_return_item(&mut self) -> Result<ReturnItem, ParseError> {
        let start = self.current_span().0;
        let expr = self.parse_expr()?;
        let end = self.prev_span_end();
        let alias = if self.eat_keyword("AS") {
            Some(self.expect_ident("an alias")?)
        } else {
            None
        };
        // A subquery in the item keeps texts of its own.
        ask(self.room, end - start + COLUMN_BYTES, true, start)?;
        let text = self.src[start..end].trim().to_string();
        Ok(ReturnItem { expr, alias, text })
    }

    // -- patterns -------------------------------------------------------

    fn parse_pattern(&mut self) -> Result<Pattern, ParseError> {
        let path = if matches!(self.peek(), Tok::Ident(_) | Tok::QuotedIdent(_))
            && self.peek_at(1) == Some(&Tok::Eq)
        {
            let name = self.expect_ident("a path variable")?;
            self.advance(); // '='
            Some(name)
        } else {
            None
        };
        for (name, shortest) in [
            ("shortestPath", Shortest::One),
            ("allShortestPaths", Shortest::All),
        ] {
            if self.eat_keyword(name) {
                let pattern = self.parse_shortest_pattern(shortest)?;
                return Ok(Pattern { path, ..pattern });
            }
        }
        let start = self.parse_node()?;
        let mut hops = vec![];
        while self.at_rel_start() {
            let rel = self.parse_rel()?;
            let end = self.parse_node()?;
            hops.push((rel, end));
        }
        Ok(Pattern {
            path,
            shortest: None,
            start,
            hops,
        })
    }

    fn at_rel_start(&self) -> bool {
        self.check(&Tok::Minus) || self.check(&Tok::LArrow)
    }

    fn parse_node(&mut self) -> Result<NodePat, ParseError> {
        self.with_nesting(|p| {
            p.expect(Tok::LParen, "'('")?;
            let mut var = p.try_var();
            let mut labels = p.parse_labels()?;
            if p.check(&Tok::Pipe) {
                let mut alternatives = std::mem::take(&mut labels);
                while p.check(&Tok::Pipe) {
                    p.advance();
                    if p.check(&Tok::Colon) {
                        p.advance();
                    }
                    alternatives.push(p.expect_ident("a label")?);
                }
                // The position names it: one name in two patterns would join them.
                let at = p.current_span().0;
                let Some(alts) = p.alts.as_mut() else {
                    return Err(p.error_here(
                        "label alternatives are only supported in MATCH and pattern comprehensions",
                    ));
                };
                if alternatives.len() < 2 {
                    return Err(p.error_here("expected a label after '|'"));
                }
                let name = var.get_or_insert_with(|| format!(" alt{at}")).clone();
                alts.push((name, alternatives));
            }
            let map = p.check(&Tok::LBrace);
            let props = p.parse_optional_map()?;
            p.expect(Tok::RParen, "')'")?;
            Ok(NodePat {
                var,
                labels,
                props,
                map,
            })
        })
    }

    fn parse_rel(&mut self) -> Result<RelPat, ParseError> {
        let incoming = self.check(&Tok::LArrow);
        self.advance(); // '-' or '<-'
        let mut rel = RelPat {
            var: None,
            types: vec![],
            direction: Direction::Both,
            props: vec![],
            length: None,
        };
        if self.check(&Tok::LBracket) {
            self.with_nesting(|p| {
                p.advance();
                rel.var = p.try_var();
                if p.check(&Tok::Colon) {
                    p.advance();
                    rel.types.push(p.expect_ident("a relationship type")?);
                    while p.check(&Tok::Pipe) {
                        p.advance();
                        if p.check(&Tok::Colon) {
                            p.advance();
                        }
                        rel.types.push(p.expect_ident("a relationship type")?);
                    }
                }
                if p.check(&Tok::Star) {
                    p.advance();
                    rel.length = Some(p.parse_length()?);
                }
                rel.props = p.parse_optional_map()?;
                p.expect(Tok::RBracket, "']'")
            })?;
        }
        // `->` closes an outgoing pattern; `-` an incoming or undirected one.
        let outgoing = match self.peek() {
            Tok::Arrow => true,
            Tok::Minus => false,
            other => {
                let found = tok_desc(other);
                return Err(self.error_here(format!("expected '-' or '->', found {found}")));
            }
        };
        self.advance();
        rel.direction = match (incoming, outgoing) {
            (false, true) => Direction::Out,
            (true, false) => Direction::In,
            _ => Direction::Both,
        };
        Ok(rel)
    }

    fn parse_length(&mut self) -> Result<(u32, Option<u32>), ParseError> {
        let bound = |p: &mut Self| -> Result<Option<u32>, ParseError> {
            match p.peek().clone() {
                Tok::Int(n) => {
                    p.advance();
                    u32::try_from(n)
                        .ok()
                        .filter(|n| *n <= MAX_VAR_LENGTH)
                        .map(Some)
                        .ok_or_else(|| {
                            p.error_here(format!(
                                "variable-length bounds must be between 0 and {MAX_VAR_LENGTH}"
                            ))
                        })
                }
                _ => Ok(None),
            }
        };
        let min = bound(self)?;
        if self.check(&Tok::DotDot) {
            self.advance();
            let max = bound(self)?;
            let min = min.unwrap_or(1);
            Ok((min, max))
        } else {
            match min {
                Some(n) => Ok((n, Some(n))),
                None => Ok((1, None)),
            }
        }
    }

    fn try_var(&mut self) -> Option<String> {
        match self.peek().clone() {
            Tok::Ident(name) | Tok::QuotedIdent(name) => {
                self.advance();
                Some(name)
            }
            _ => None,
        }
    }

    fn parse_optional_map(&mut self) -> Result<Vec<(String, Expr)>, ParseError> {
        if self.check(&Tok::LBrace) {
            let (items, depth) = self.parse_map()?;
            self.deepest = self.deepest.max(depth);
            Ok(items)
        } else if self.check(&Tok::Dollar) {
            Err(self.error_here(
                "not supported yet: a parameter map in a pattern; use {key: $param.key}",
            ))
        } else {
            Ok(Vec::new())
        }
    }

    fn parse_map(&mut self) -> Result<(Vec<(String, Expr)>, usize), ParseError> {
        self.with_nesting(|p| {
            p.expect(Tok::LBrace, "'{'")?;
            let mut items = Vec::new();
            let mut max_depth = 0;
            if !p.check(&Tok::RBrace) {
                loop {
                    let key = p.expect_key()?;
                    p.expect(Tok::Colon, "':'")?;
                    let value = p.parse_expr_depth()?;
                    max_depth = max_depth.max(value.depth);
                    items.push((key, value.expr));
                    if p.check(&Tok::Comma) {
                        p.advance();
                        continue;
                    }
                    break;
                }
            }
            p.expect(Tok::RBrace, "'}'")?;
            Ok((items, max_depth))
        })
    }

    /// Map keys may also be quoted strings.
    fn expect_key(&mut self) -> Result<String, ParseError> {
        if let Tok::Str(key) = self.peek().clone() {
            self.advance();
            return Ok(key);
        }
        self.expect_ident("a property key")
    }

    // -- expressions ------------------------------------------------------

    fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        let parsed = self.parse_expr_depth()?;
        self.deepest = self.deepest.max(parsed.depth);
        Ok(parsed.expr)
    }

    fn parse_expr_depth(&mut self) -> Result<ParsedExpr, ParseError> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<ParsedExpr, ParseError> {
        let mut left = self.parse_xor()?;
        while self.check_keyword("OR") {
            let offset = self.current_span().0;
            self.advance();
            let right = self.parse_xor()?;
            left = self.wrap(
                &[left.depth, right.depth],
                offset,
                Expr::Or(Box::new(left.expr), Box::new(right.expr)),
            )?;
        }
        Ok(left)
    }

    fn parse_xor(&mut self) -> Result<ParsedExpr, ParseError> {
        let mut left = self.parse_and()?;
        while self.check_keyword("XOR") {
            let offset = self.current_span().0;
            self.advance();
            let right = self.parse_and()?;
            left = self.wrap(
                &[left.depth, right.depth],
                offset,
                Expr::Xor(Box::new(left.expr), Box::new(right.expr)),
            )?;
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<ParsedExpr, ParseError> {
        let mut left = self.parse_not()?;
        while self.check_keyword("AND") {
            let offset = self.current_span().0;
            self.advance();
            let right = self.parse_not()?;
            left = self.wrap(
                &[left.depth, right.depth],
                offset,
                Expr::And(Box::new(left.expr), Box::new(right.expr)),
            )?;
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<ParsedExpr, ParseError> {
        if self.check_keyword("NOT") {
            let offset = self.current_span().0;
            self.advance();
            // The depth of a finished subtree is checked on the way back up, too late for a
            // prefix chain: count the recursion itself.
            let inner = self.with_nesting(|p| p.parse_not())?;
            self.wrap(&[inner.depth], offset, Expr::Not(Box::new(inner.expr)))
        } else {
            self.parse_cmp()
        }
    }

    fn parse_cmp(&mut self) -> Result<ParsedExpr, ParseError> {
        let left = self.parse_additive()?;
        let mut left = self.parse_predicates(left)?;
        // Whether `left` is a comparison the next operator continues (`a < b < c`).
        let mut linked = false;
        loop {
            let offset = self.current_span().0;
            let op = match self.peek() {
                Tok::Eq => CmpOp::Eq,
                Tok::Ne => CmpOp::Ne,
                Tok::Lt => CmpOp::Lt,
                Tok::Le => CmpOp::Le,
                Tok::Gt => CmpOp::Gt,
                Tok::Ge => CmpOp::Ge,
                _ => break,
            };
            self.advance();
            let right = self.parse_additive()?;
            let right = self.parse_predicates(right)?;
            left = self.link(left, linked, op, right, offset)?;
            linked = true;
        }
        if linked {
            left.expr = split_chain(left.expr);
        }
        Ok(left)
    }

    /// `IS NULL`, `IN`, the text operators and `=~` after an operand. They bind tighter than a
    /// comparison: `a = b IS NULL` is `a = (b IS NULL)`. Out of line, as `link` is.
    #[inline(never)]
    fn parse_predicates(&mut self, mut left: ParsedExpr) -> Result<ParsedExpr, ParseError> {
        loop {
            let offset = self.current_span().0;
            if self.check_keyword("IS") {
                self.advance();
                let negated = self.eat_keyword("NOT");
                if !self.eat_keyword("NULL") {
                    return Err(self.error_here("expected NULL after IS"));
                }
                left = self.wrap(
                    &[left.depth],
                    offset,
                    Expr::IsNull(Box::new(left.expr), negated),
                )?;
                continue;
            }
            if self.check_keyword("IN") {
                self.advance();
                let right = self.parse_additive()?;
                left = self.wrap(
                    &[left.depth, right.depth],
                    offset,
                    Expr::In(Box::new(left.expr), Box::new(right.expr)),
                )?;
                continue;
            }
            let text = if self.check_keyword("STARTS") && self.keyword_at(1, "WITH") {
                Some(TextOp::StartsWith)
            } else if self.check_keyword("ENDS") && self.keyword_at(1, "WITH") {
                Some(TextOp::EndsWith)
            } else if self.check_keyword("CONTAINS") {
                Some(TextOp::Contains)
            } else {
                None
            };
            if let Some(op) = text {
                self.advance();
                if op != TextOp::Contains {
                    self.advance(); // WITH
                }
                let right = self.parse_additive()?;
                left = self.wrap(
                    &[left.depth, right.depth],
                    offset,
                    Expr::Text(Box::new(left.expr), op, Box::new(right.expr)),
                )?;
                continue;
            }
            if self.check(&Tok::RegexMatch) {
                self.advance();
                let right = self.parse_additive()?;
                left = self.wrap(
                    &[left.depth, right.depth],
                    offset,
                    Expr::Text(Box::new(left.expr), TextOp::Regex, Box::new(right.expr)),
                )?;
                continue;
            }
            return Ok(left);
        }
    }

    /// One comparison, or one more link of the chain in `left`. Out of line: this runs inside
    /// the recursive descent, whose frames must stay small.
    #[inline(never)]
    fn link(
        &self,
        left: ParsedExpr,
        linked: bool,
        op: CmpOp,
        right: ParsedExpr,
        offset: usize,
    ) -> Result<ParsedExpr, ParseError> {
        let depths = [left.depth, right.depth];
        let expr = match left.expr {
            Expr::Cmp(a, first, b) if linked => Expr::Chain(a, vec![(first, *b), (op, right.expr)]),
            Expr::Chain(a, mut rest) if linked => {
                rest.push((op, right.expr));
                Expr::Chain(a, rest)
            }
            left => Expr::Cmp(Box::new(left), op, Box::new(right.expr)),
        };
        self.wrap(&depths, offset, expr)
    }

    fn parse_additive(&mut self) -> Result<ParsedExpr, ParseError> {
        let mut left = self.parse_multiplicative()?;
        loop {
            if self.check(&Tok::Pipe) && self.peek_at(1) == Some(&Tok::Pipe) {
                let offset = self.current_span().0;
                self.advance();
                self.advance();
                let right = self.parse_multiplicative()?;
                left = self.wrap(
                    &[left.depth, right.depth],
                    offset,
                    Expr::Call {
                        name: "||".into(),
                        distinct: false,
                        args: vec![left.expr, right.expr],
                    },
                )?;
                continue;
            }
            let op = match self.peek() {
                Tok::Plus => ArithOp::Add,
                Tok::Minus => ArithOp::Sub,
                _ => return Ok(left),
            };
            let offset = self.current_span().0;
            self.advance();
            let right = self.parse_multiplicative()?;
            left = self.wrap(
                &[left.depth, right.depth],
                offset,
                Expr::Arith(Box::new(left.expr), op, Box::new(right.expr)),
            )?;
        }
    }

    fn parse_multiplicative(&mut self) -> Result<ParsedExpr, ParseError> {
        let mut left = self.parse_power()?;
        loop {
            let op = match self.peek() {
                Tok::Star => ArithOp::Mul,
                Tok::Slash => ArithOp::Div,
                Tok::Percent => ArithOp::Mod,
                _ => return Ok(left),
            };
            let offset = self.current_span().0;
            self.advance();
            let right = self.parse_power()?;
            left = self.wrap(
                &[left.depth, right.depth],
                offset,
                Expr::Arith(Box::new(left.expr), op, Box::new(right.expr)),
            )?;
        }
    }

    fn parse_power(&mut self) -> Result<ParsedExpr, ParseError> {
        let mut left = self.parse_unary()?;
        while self.check(&Tok::Caret) {
            let offset = self.current_span().0;
            self.advance();
            let right = self.parse_unary()?;
            left = self.wrap(
                &[left.depth, right.depth],
                offset,
                Expr::Arith(Box::new(left.expr), ArithOp::Pow, Box::new(right.expr)),
            )?;
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<ParsedExpr, ParseError> {
        let start = self.current_span().0;
        match self.peek().clone() {
            Tok::Minus => {
                self.advance();
                match self.peek().clone() {
                    Tok::MinIntMagnitude => {
                        self.advance();
                        self.parse_postfix(ParsedExpr::leaf(Expr::Literal(Value::Int(i64::MIN))))
                    }
                    Tok::Int(n) => {
                        self.advance();
                        let neg = n
                            .checked_neg()
                            .ok_or_else(|| self.error_at(start, "integer literal out of range"))?;
                        self.parse_postfix(ParsedExpr::leaf(Expr::Literal(Value::Int(neg))))
                    }
                    Tok::Float(f) => {
                        self.advance();
                        self.parse_postfix(ParsedExpr::leaf(Expr::Literal(Value::Float(-f))))
                    }
                    _ => {
                        let inner = self.with_nesting(|p| p.parse_unary())?;
                        self.wrap(&[inner.depth], start, Expr::Neg(Box::new(inner.expr)))
                    }
                }
            }
            Tok::Plus => {
                self.advance();
                self.with_nesting(|p| p.parse_unary())
            }
            _ => {
                let atom = self.parse_atom()?;
                self.parse_postfix(atom)
            }
        }
    }

    fn parse_postfix(&mut self, mut base: ParsedExpr) -> Result<ParsedExpr, ParseError> {
        loop {
            let offset = self.current_span().0;
            match self.peek() {
                Tok::Dot => {
                    self.advance();
                    let key = self.expect_ident("a property key")?;
                    base =
                        self.wrap(&[base.depth], offset, Expr::Prop(Box::new(base.expr), key))?;
                }
                Tok::LBracket => {
                    base = self.with_nesting(|p| {
                        p.advance();
                        let start = if p.check(&Tok::DotDot) {
                            None
                        } else {
                            Some(p.parse_expr_depth()?)
                        };
                        if p.check(&Tok::DotDot) {
                            p.advance();
                            let end = if p.check(&Tok::RBracket) {
                                None
                            } else {
                                Some(p.parse_expr_depth()?)
                            };
                            p.expect(Tok::RBracket, "']'")?;
                            let depths = [
                                base.depth,
                                start.as_ref().map_or(0, |e| e.depth),
                                end.as_ref().map_or(0, |e| e.depth),
                            ];
                            p.wrap(
                                &depths,
                                offset,
                                Expr::Slice(
                                    Box::new(base.expr),
                                    start.map(|e| Box::new(e.expr)),
                                    end.map(|e| Box::new(e.expr)),
                                ),
                            )
                        } else {
                            let index = start.ok_or_else(|| p.error_here("expected an index"))?;
                            p.expect(Tok::RBracket, "']'")?;
                            p.wrap(
                                &[base.depth, index.depth],
                                offset,
                                Expr::Index(Box::new(base.expr), Box::new(index.expr)),
                            )
                        }
                    })?;
                }
                Tok::Colon if matches!(base.expr, Expr::Var(_)) => {
                    let labels = self.parse_labels()?;
                    base = self.wrap(
                        &[base.depth],
                        offset,
                        Expr::HasLabels(Box::new(base.expr), labels),
                    )?;
                }
                _ => return Ok(base),
            }
        }
    }

    fn parse_atom(&mut self) -> Result<ParsedExpr, ParseError> {
        let start = self.current_span().0;
        match self.peek().clone() {
            Tok::MinIntMagnitude => Err(self.error_at(start, "integer literal out of range")),
            Tok::Int(n) => {
                self.advance();
                Ok(ParsedExpr::leaf(Expr::Literal(Value::Int(n))))
            }
            Tok::Float(f) => {
                self.advance();
                Ok(ParsedExpr::leaf(Expr::Literal(Value::Float(f))))
            }
            Tok::Str(s) => {
                self.advance();
                Ok(ParsedExpr::leaf(Expr::Literal(Value::Str(s))))
            }
            Tok::Dollar => {
                self.advance();
                let name = match self.peek().clone() {
                    Tok::Int(n) => {
                        self.advance();
                        n.to_string()
                    }
                    _ => self.expect_ident("a parameter name")?,
                };
                Ok(ParsedExpr::leaf(Expr::Param(name)))
            }
            Tok::LBracket => self.parse_list_or_comprehension(start),
            Tok::LBrace => {
                let (items, child_depth) = self.parse_map()?;
                self.wrap(&[child_depth], start, Expr::Map(items))
            }
            Tok::LParen => {
                if let Some(pattern) = self.try_pattern_predicate()? {
                    if let Some(bare) = &mut self.strict {
                        bare.insert(start);
                    }
                    return Ok(ParsedExpr::leaf(Expr::Exists(
                        Box::new(pattern),
                        SubqueryId(start),
                    )));
                }
                self.with_nesting(|p| {
                    p.expect(Tok::LParen, "'('")?;
                    let inner = p.parse_expr_depth()?;
                    p.expect(Tok::RParen, "')'")?;
                    p.wrap(&[inner.depth], start, inner.expr)
                })
            }
            Tok::Ident(name) => self.parse_ident_atom(start, name),
            Tok::QuotedIdent(name) => {
                self.advance();
                Ok(ParsedExpr::leaf(Expr::Var(name)))
            }
            other => Err(self.error_at(
                start,
                format!("expected an expression, found {}", tok_desc(&other)),
            )),
        }
    }

    /// A parenthesized node followed by a relationship is a pattern predicate.
    fn try_pattern_predicate(&mut self) -> Result<Option<Pattern>, ParseError> {
        let saved = (self.pos, self.depth);
        let is_pattern = self.parse_node().is_ok() && self.at_rel_start();
        (self.pos, self.depth) = saved;
        if !is_pattern {
            return Ok(None);
        }
        match self.parse_pattern() {
            Ok(pattern) => Ok(Some(pattern)),
            // `(x) - 1` is arithmetic, not a relationship.
            Err(_) => {
                (self.pos, self.depth) = saved;
                Ok(None)
            }
        }
    }

    fn parse_list_or_comprehension(&mut self, start: usize) -> Result<ParsedExpr, ParseError> {
        if self.at_pattern_comprehension() {
            return self.parse_pattern_comprehension(start);
        }
        let comprehension = matches!(self.peek_at(1), Some(Tok::Ident(_) | Tok::QuotedIdent(_)))
            && matches!(self.peek_at(2), Some(Tok::Ident(kw)) if kw.eq_ignore_ascii_case("IN"));
        self.with_nesting(|p| {
            p.expect(Tok::LBracket, "'['")?;
            if comprehension {
                let var = p.expect_ident("a variable")?;
                p.advance(); // IN
                let list = p.parse_expr_depth()?;
                let filter = if p.eat_keyword("WHERE") {
                    Some(p.parse_expr_depth()?)
                } else {
                    None
                };
                let map = if p.check(&Tok::Pipe) {
                    p.advance();
                    Some(p.parse_expr_depth()?)
                } else {
                    None
                };
                p.expect(Tok::RBracket, "']'")?;
                let depths = [
                    list.depth,
                    filter.as_ref().map_or(0, |e| e.depth),
                    map.as_ref().map_or(0, |e| e.depth),
                ];
                return p.wrap(
                    &depths,
                    start,
                    Expr::ListComp {
                        var,
                        list: Box::new(list.expr),
                        filter: filter.map(|e| Box::new(e.expr)),
                        map: map.map(|e| Box::new(e.expr)),
                    },
                );
            }
            let mut items = Vec::new();
            let mut max_depth = 0;
            if !p.check(&Tok::RBracket) {
                loop {
                    let value = p.parse_expr_depth()?;
                    max_depth = max_depth.max(value.depth);
                    items.push(value.expr);
                    if p.check(&Tok::Comma) {
                        p.advance();
                        continue;
                    }
                    break;
                }
            }
            p.expect(Tok::RBracket, "']'")?;
            p.wrap(&[max_depth], start, Expr::List(items))
        })
    }

    fn parse_ident_atom(&mut self, start: usize, name: String) -> Result<ParsedExpr, ParseError> {
        let upper = name.to_ascii_uppercase();
        match upper.as_str() {
            "TRUE" => {
                self.advance();
                return Ok(ParsedExpr::leaf(Expr::Literal(Value::Bool(true))));
            }
            "FALSE" => {
                self.advance();
                return Ok(ParsedExpr::leaf(Expr::Literal(Value::Bool(false))));
            }
            "NULL" => {
                self.advance();
                return Ok(ParsedExpr::leaf(Expr::Literal(Value::Null)));
            }
            "CASE" => return self.parse_case(start),
            _ => {}
        }
        if let Some(kind) = self.subquery_kind(&upper) {
            return self.parse_subquery_expr(start, kind);
        }
        // Namespaced function names: `a.b(...)`.
        let mut ahead = 1;
        let mut qualified = name.clone();
        while self.peek_at(ahead) == Some(&Tok::Dot)
            && matches!(self.peek_at(ahead + 1), Some(Tok::Ident(_)))
            && matches!(self.peek_at(ahead + 2), Some(Tok::Dot | Tok::LParen))
        {
            if let Some(Tok::Ident(part)) = self.peek_at(ahead + 1) {
                qualified.push('.');
                qualified.push_str(part);
            }
            ahead += 2;
        }
        if self.peek_at(ahead) == Some(&Tok::LParen) {
            for _ in 0..ahead {
                self.advance();
            }
            match upper.as_str() {
                "SHORTESTPATH" => return self.parse_shortest_expr(start, Shortest::One),
                "ALLSHORTESTPATHS" => return self.parse_shortest_expr(start, Shortest::All),
                _ => {}
            }
            return self.parse_function(start, qualified.to_ascii_lowercase());
        }
        self.advance();
        if self.check(&Tok::LBrace) {
            return self.parse_map_projection(start, name);
        }
        Ok(ParsedExpr::leaf(Expr::Var(name)))
    }

    fn parse_case(&mut self, start: usize) -> Result<ParsedExpr, ParseError> {
        self.advance(); // CASE
        self.with_nesting(|p| {
            let operand = if p.check_keyword("WHEN") {
                None
            } else {
                Some(p.parse_expr_depth()?)
            };
            let mut depths = vec![operand.as_ref().map_or(0, |e| e.depth)];
            let mut whens = vec![];
            while p.eat_keyword("WHEN") {
                let when = p.parse_expr_depth()?;
                p.expect_keyword("THEN")?;
                let then = p.parse_expr_depth()?;
                depths.extend([when.depth, then.depth]);
                whens.push((when.expr, then.expr));
            }
            if whens.is_empty() {
                return Err(p.error_here("CASE needs at least one WHEN"));
            }
            let otherwise = if p.eat_keyword("ELSE") {
                let value = p.parse_expr_depth()?;
                depths.push(value.depth);
                Some(Box::new(value.expr))
            } else {
                None
            };
            p.expect_keyword("END")?;
            p.wrap(
                &depths,
                start,
                Expr::Case {
                    operand: operand.map(|e| Box::new(e.expr)),
                    whens,
                    otherwise,
                },
            )
        })
    }

    fn parse_map_projection(
        &mut self,
        start: usize,
        var: String,
    ) -> Result<ParsedExpr, ParseError> {
        self.with_nesting(|p| {
            p.expect(Tok::LBrace, "'{'")?;
            let mut items = vec![];
            let mut depth = 0;
            if !p.check(&Tok::RBrace) {
                loop {
                    if p.check(&Tok::Dot) {
                        p.advance();
                        if p.check(&Tok::Star) {
                            p.advance();
                            items.push(MapItem::AllProps);
                        } else {
                            items.push(MapItem::Prop(p.expect_ident("a property key")?));
                        }
                    } else {
                        let key = p.expect_key()?;
                        if p.check(&Tok::Colon) {
                            p.advance();
                            let value = p.parse_expr_depth()?;
                            depth = depth.max(value.depth);
                            items.push(MapItem::Entry(key, value.expr));
                        } else {
                            items.push(MapItem::Entry(key.clone(), Expr::Var(key)));
                        }
                    }
                    if !p.check(&Tok::Comma) {
                        break;
                    }
                    p.advance();
                }
            }
            p.expect(Tok::RBrace, "'}'")?;
            p.wrap(&[depth], start, Expr::MapProjection { var, items })
        })
    }

    fn parse_function(&mut self, start: usize, name: String) -> Result<ParsedExpr, ParseError> {
        self.with_nesting(|p| {
            p.expect(Tok::LParen, "'('")?;
            match name.as_str() {
                "count" if p.check(&Tok::Star) => {
                    p.advance();
                    p.expect(Tok::RParen, "')'")?;
                    return Ok(ParsedExpr::leaf(Expr::CountStar));
                }
                "exists" if p.check(&Tok::LParen) => {
                    if let Some(pattern) = p.try_pattern_predicate()? {
                        p.expect(Tok::RParen, "')'")?;
                        return Ok(ParsedExpr::leaf(Expr::Exists(
                            Box::new(pattern),
                            SubqueryId(start),
                        )));
                    }
                }
                "all" | "any" | "none" | "single" => {
                    let kind = match name.as_str() {
                        "all" => Quantifier::All,
                        "any" => Quantifier::Any,
                        "none" => Quantifier::None,
                        _ => Quantifier::Single,
                    };
                    let var = p.expect_ident("a variable")?;
                    p.expect_keyword("IN")?;
                    let list = p.parse_expr_depth()?;
                    p.expect_keyword("WHERE")?;
                    let predicate = p.parse_expr_depth()?;
                    p.expect(Tok::RParen, "')'")?;
                    return p.wrap(
                        &[list.depth, predicate.depth],
                        start,
                        Expr::Quantifier {
                            kind,
                            var,
                            list: Box::new(list.expr),
                            predicate: Box::new(predicate.expr),
                        },
                    );
                }
                "reduce" => {
                    let acc = p.expect_ident("an accumulator")?;
                    p.expect(Tok::Eq, "'='")?;
                    let init = p.parse_expr_depth()?;
                    p.expect(Tok::Comma, "','")?;
                    let var = p.expect_ident("a variable")?;
                    p.expect_keyword("IN")?;
                    let list = p.parse_expr_depth()?;
                    p.expect(Tok::Pipe, "'|'")?;
                    let expr = p.parse_expr_depth()?;
                    p.expect(Tok::RParen, "')'")?;
                    return p.wrap(
                        &[init.depth, list.depth, expr.depth],
                        start,
                        Expr::Reduce {
                            acc,
                            init: Box::new(init.expr),
                            var,
                            list: Box::new(list.expr),
                            expr: Box::new(expr.expr),
                        },
                    );
                }
                _ => {}
            }
            let distinct = p.eat_keyword("DISTINCT");
            let mut args = Vec::new();
            let mut max_depth = 0;
            if !p.check(&Tok::RParen) {
                loop {
                    let argument = p.parse_expr_depth()?;
                    max_depth = max_depth.max(argument.depth);
                    args.push(argument.expr);
                    if !p.check(&Tok::Comma) {
                        break;
                    }
                    p.advance();
                }
            }
            p.expect(Tok::RParen, "')'")?;
            if !crate::functions::known(&name) {
                return Err(p.error_at(start, format!("not supported yet: function {name}")));
            }
            let (min, max) = crate::functions::arity(&name);
            if args.len() < min || args.len() > max {
                return Err(p.error_at(start, format!("wrong number of arguments for {name}")));
            }
            if name == "range" && p.strict.is_some() {
                let guarded = args.into_iter().map(|e| p.guard(strict::INTEGER, e));
                args = guarded.collect::<Result<_, _>>()?;
                max_depth += 1;
            }
            p.wrap(
                &[max_depth],
                start,
                Expr::Call {
                    name,
                    distinct,
                    args,
                },
            )
        })
    }
}

const EXPECTED_CLAUSE: &str =
    "expected a clause (MATCH, OPTIONAL MATCH, MERGE, CREATE, SET, REMOVE, DELETE, UNWIND, WITH, CALL, SHOW INDEXES or RETURN)";

fn tok_desc(t: &Tok) -> String {
    let short = |s: &str| match s.char_indices().nth(100) {
        None => s.to_owned(),
        Some((end, _)) => format!("{}...", &s[..end]),
    };
    match t {
        Tok::LParen => "'('".to_string(),
        Tok::RParen => "')'".to_string(),
        Tok::LBracket => "'['".to_string(),
        Tok::RBracket => "']'".to_string(),
        Tok::LBrace => "'{'".to_string(),
        Tok::RBrace => "'}'".to_string(),
        Tok::Colon => "':'".to_string(),
        Tok::Comma => "','".to_string(),
        Tok::Dot => "'.'".to_string(),
        Tok::Dollar => "'$'".to_string(),
        Tok::Semicolon => "';'".to_string(),
        Tok::Star => "'*'".to_string(),
        Tok::Minus => "'-'".to_string(),
        Tok::Plus => "'+'".to_string(),
        Tok::PlusEq => "'+='".to_string(),
        Tok::Slash => "'/'".to_string(),
        Tok::Percent => "'%'".to_string(),
        Tok::Caret => "'^'".to_string(),
        Tok::Pipe => "'|'".to_string(),
        Tok::DotDot => "'..'".to_string(),
        Tok::RegexMatch => "'=~'".to_string(),
        Tok::Eq => "'='".to_string(),
        Tok::Ne => "'<>'".to_string(),
        Tok::Lt => "'<'".to_string(),
        Tok::Le => "'<='".to_string(),
        Tok::Gt => "'>'".to_string(),
        Tok::Ge => "'>='".to_string(),
        Tok::Arrow => "'->'".to_string(),
        Tok::LArrow => "'<-'".to_string(),
        Tok::Ident(s) => format!("identifier '{}'", short(s)),
        Tok::QuotedIdent(s) => format!("identifier `{}`", short(s)),
        Tok::Int(n) => format!("integer {n}"),
        Tok::MinIntMagnitude => "integer magnitude 9223372036854775808".into(),
        Tok::Float(f) => format!("float {f}"),
        Tok::Str(s) => format!("string {:?}", short(s)),
        Tok::Eof => "end of input".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_core::value::Value;

    fn s(v: &str) -> Expr {
        Expr::Literal(Value::Str(v.into()))
    }

    fn only_return(q: &Query) -> &Projection {
        match q.clauses.last() {
            Some(Clause::Return(p)) => p,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn create_with_properties() {
        let q = parse("CREATE (c:Customer {entity_id: 'c1', name: \"Ana\"})").unwrap();
        assert_eq!(
            q.clauses,
            vec![Clause::Create(vec![Pattern {
                path: None,
                shortest: None,
                start: NodePat {
                    var: Some("c".into()),
                    labels: vec!["Customer".into()],
                    props: vec![("entity_id".into(), s("c1")), ("name".into(), s("Ana"))],
                    map: true,
                },
                hops: vec![],
            }])]
        );
    }

    #[test]
    fn merge_with_on_create_on_match_set_and_remove() {
        let q = parse(
            "merge (c:Customer {entity_id: $id}) on create set c.name = $name on match set c += $m, c.age = 30 remove c.old",
        )
        .unwrap();
        let Clause::Merge {
            on_create,
            on_match,
            ..
        } = &q.clauses[0]
        else {
            panic!()
        };
        assert_eq!(on_create.len(), 1);
        assert_eq!(
            on_match,
            &vec![
                SetItem::Merge {
                    var: "c".into(),
                    value: Expr::Param("m".into())
                },
                SetItem::Prop {
                    var: "c".into(),
                    prop: "age".into(),
                    value: Expr::Literal(Value::Int(30))
                },
            ]
        );
        assert_eq!(
            q.clauses[1],
            Clause::Remove(vec![SetItem::Prop {
                var: "c".into(),
                prop: "old".into(),
                value: Expr::Literal(Value::Null)
            }])
        );
    }

    #[test]
    fn multi_hop_variable_length_untyped_and_undirected_patterns() {
        let q =
            parse("MATCH p = (a:A)-[:X|:Y]->(b)<-[r*1..3]-(c)-[*]-(d)--(e)-->(f)<--(g) RETURN p")
                .unwrap();
        let Clause::Match { patterns, .. } = &q.clauses[0] else {
            panic!()
        };
        let pattern = &patterns[0];
        assert_eq!(pattern.path.as_deref(), Some("p"));
        let hops: Vec<_> = pattern
            .hops
            .iter()
            .map(|(r, _)| (r.types.clone(), r.direction, r.length))
            .collect();
        assert_eq!(
            hops,
            vec![
                (vec!["X".to_string(), "Y".to_string()], Direction::Out, None),
                (vec![], Direction::In, Some((1, Some(3)))),
                (vec![], Direction::Both, Some((1, None))),
                (vec![], Direction::Both, None),
                (vec![], Direction::Out, None),
                (vec![], Direction::In, None),
            ]
        );
        for (source, length) in [
            ("*2", (2, Some(2))),
            ("*..4", (1, Some(4))),
            ("*0..", (0, None)),
        ] {
            let q = parse(&format!("MATCH (a)-[{source}]->(b) RETURN b")).unwrap();
            let Clause::Match { patterns, .. } = &q.clauses[0] else {
                panic!()
            };
            assert_eq!(patterns[0].hops[0].0.length, Some(length), "{source}");
        }
        assert!(parse("MATCH (a)-[*1..65]->(b) RETURN b").is_err());
    }

    #[test]
    fn optional_match_with_and_projection_clauses() {
        let q = parse(
            "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BUYS]->(p) WITH DISTINCT c, count(p) AS n WHERE n > 1 RETURN c.name AS name, n ORDER BY n DESC, name SKIP 1 LIMIT 5",
        )
        .unwrap();
        assert!(matches!(q.clauses[1], Clause::Match { optional: true, .. }));
        let Clause::With(with) = &q.clauses[2] else {
            panic!()
        };
        assert!(with.distinct && with.where_.is_some());
        let ret = only_return(&q);
        assert_eq!(ret.order.len(), 2);
        assert!(ret.order[0].descending && !ret.order[1].descending);
        assert_eq!(ret.skip, Some(Expr::Literal(Value::Int(1))));
        assert!(parse("RETURN 1 LIMIT 1 SKIP 1").is_err());
        assert!(parse("RETURN 1 LIMIT 5 ORDER BY 1").is_err());
    }

    #[test]
    fn expressions_follow_cypher_precedence() {
        let q = parse("RETURN 1 + 2 * 3 ^ 2 - -4 % 3 AS x").unwrap();
        let Expr::Arith(_, ArithOp::Sub, right) = &only_return(&q).items[0].expr else {
            panic!()
        };
        assert!(matches!(right.as_ref(), Expr::Arith(_, ArithOp::Mod, _)));
        let q = parse("RETURN NOT a.x STARTS WITH 'b' OR c XOR d AND e IS NOT NULL").unwrap();
        assert!(matches!(only_return(&q).items[0].expr, Expr::Or(_, _)));
        let q = parse("RETURN n:Person, xs[0], xs[1..], xs[..-1], m['k'], 'a' + 1 <> 'b'").unwrap();
        let items: Vec<_> = only_return(&q).items.iter().map(|i| &i.expr).collect();
        assert!(
            matches!(items[0], Expr::HasLabels(_, labels) if labels == &vec!["Person".to_string()])
        );
        assert!(matches!(items[1], Expr::Index(_, _)));
        assert!(matches!(items[2], Expr::Slice(_, Some(_), None)));
        assert!(matches!(items[3], Expr::Slice(_, None, Some(_))));
        assert!(matches!(items[5], Expr::Cmp(_, CmpOp::Ne, _)));
    }

    /// openCypher TCK, Precedence1 to 4: null, list and text predicates before comparisons.
    #[test]
    fn predicates_bind_tighter_than_comparisons() {
        let item = |text: &str| {
            let q = parse(&format!("RETURN {text}")).unwrap();
            format!("{:?}", only_return(&q).items[0].expr)
        };
        for (plain, grouped) in [
            ("a = b IS NULL", "a = (b IS NULL)"),
            ("a IS NULL = b IS NOT NULL", "(a IS NULL) = (b IS NOT NULL)"),
            ("a <> b IN c", "a <> (b IN c)"),
            ("a IN b = c", "(a IN b) = c"),
            ("a = b STARTS WITH c", "a = (b STARTS WITH c)"),
            ("a = b ENDS WITH c", "a = (b ENDS WITH c)"),
            ("a = b CONTAINS c", "a = (b CONTAINS c)"),
            ("a = b =~ c", "a = (b =~ c)"),
            ("a < b < c IS NULL", "a < b < (c IS NULL)"),
            ("a + b IN c", "(a + b) IN c"),
            ("NOT a IN b", "NOT (a IN b)"),
        ] {
            assert_eq!(item(plain), item(grouped), "{plain}");
        }
        assert_ne!(item("a = b IS NULL"), item("(a = b) IS NULL"));
    }

    #[test]
    fn case_comprehensions_quantifiers_reduce_and_map_projection() {
        let q = parse(
            "RETURN CASE x WHEN 1 THEN 'a' ELSE 'b' END, CASE WHEN x > 1 THEN 1 END, [y IN xs WHERE y > 1 | y * 2], [y IN xs], any(y IN xs WHERE y = 1), reduce(s = 0, y IN xs | s + y), n {.name, .*, total: 1, x}",
        )
        .unwrap();
        let items: Vec<_> = only_return(&q).items.iter().map(|i| &i.expr).collect();
        assert!(matches!(
            items[0],
            Expr::Case {
                operand: Some(_),
                ..
            }
        ));
        assert!(matches!(
            items[1],
            Expr::Case {
                operand: None,
                otherwise: None,
                ..
            }
        ));
        assert!(matches!(
            items[2],
            Expr::ListComp {
                filter: Some(_),
                map: Some(_),
                ..
            }
        ));
        assert!(matches!(
            items[3],
            Expr::ListComp {
                filter: None,
                map: None,
                ..
            }
        ));
        assert!(matches!(
            items[4],
            Expr::Quantifier {
                kind: Quantifier::Any,
                ..
            }
        ));
        assert!(matches!(items[5], Expr::Reduce { .. }));
        let Expr::MapProjection {
            var,
            items: entries,
        } = items[6]
        else {
            panic!()
        };
        assert_eq!(var, "n");
        assert_eq!(entries.len(), 4);
    }

    #[test]
    fn functions_aggregates_and_pattern_predicates() {
        let q = parse("MATCH (n) WHERE (n)-[:KNOWS]->(:Person) AND exists((n)<--()) RETURN count(DISTINCT n.x), labels(n), toLower(n.name)").unwrap();
        let Clause::Match {
            where_: Some(Expr::And(a, b)),
            ..
        } = &q.clauses[0]
        else {
            panic!()
        };
        assert!(matches!(a.as_ref(), Expr::Exists(..)));
        assert!(matches!(b.as_ref(), Expr::Exists(..)));
        let items = &only_return(&q).items;
        assert!(
            matches!(&items[0].expr, Expr::Call { name, distinct: true, .. } if name == "count")
        );
        assert!(matches!(&items[2].expr, Expr::Call { name, .. } if name == "tolower"));
        let e = parse("RETURN foo(1)").unwrap_err();
        assert!(
            e.message.starts_with("not supported yet: function foo"),
            "{}",
            e.message
        );
        assert!(parse("RETURN (1) - 1").is_ok());
    }

    #[test]
    fn ddl_maps_to_catalog_procedures() {
        for (source, args) in [
            ("CREATE INDEX FOR (n:L) ON (n.p)", 4),
            ("CREATE INDEX idx IF NOT EXISTS FOR (n:L) ON (n.p)", 4),
            ("CREATE INDEX ON :L(p)", 4),
        ] {
            let q = parse(source).unwrap();
            let Clause::Call {
                name, args: given, ..
            } = &q.clauses[0]
            else {
                panic!()
            };
            assert_eq!(
                (name.as_str(), given.len()),
                ("db.createIndex", args),
                "{source}"
            );
        }
        let q = parse("DROP INDEX idx IF EXISTS").unwrap();
        assert!(matches!(&q.clauses[0], Clause::Call { name, args, .. }
            if name == "db.dropIndex" && args[1] == Expr::Literal(Value::Bool(true))));
        let q = parse("CREATE INDEX idx IF NOT EXISTS FOR (n:L) ON (n.p)").unwrap();
        assert!(matches!(&q.clauses[0], Clause::Call { args, .. }
            if args[3] == Expr::Literal(Value::Bool(true))));
        assert!(parse("CREATE INDEX FOR (n:L) ON (m.p)").is_err());
    }

    #[test]
    fn fulltext_ddl_maps_to_its_catalog_procedure() {
        let q = parse(
            "CREATE FULLTEXT INDEX t IF NOT EXISTS FOR (n:L) ON EACH [n.a, n.`b c`] \
             OPTIONS {indexConfig: {`fulltext.analyzer`: 'standard-folding'}}",
        )
        .unwrap();
        let Clause::Call { name, args, .. } = &q.clauses[0] else {
            panic!()
        };
        assert_eq!(name, "db.createFulltextIndex");
        assert_eq!(args[0], Expr::Literal(Value::Str("t".into())));
        assert_eq!(args[1], Expr::Literal(Value::Str("L".into())));
        assert_eq!(
            args[2],
            Expr::List(vec![
                Expr::Literal(Value::Str("a".into())),
                Expr::Literal(Value::Str("b c".into())),
            ])
        );
        assert!(matches!(&args[3], Expr::Map(items) if items[0].0 == "indexConfig"));
        assert_eq!(args[4], Expr::Literal(Value::Bool(true)));
        let q = parse("CREATE FULLTEXT INDEX t FOR (n:L) ON EACH [n.a]").unwrap();
        assert!(matches!(&q.clauses[0], Clause::Call { args, .. }
            if args[3] == Expr::Literal(Value::Null) && args[4] == Expr::Literal(Value::Bool(false))));
        for (source, message) in [
            (
                "CREATE FULLTEXT INDEX t FOR (n:A|B) ON EACH [n.a]",
                "full-text indexes on several labels are not supported",
            ),
            (
                "CREATE FULLTEXT INDEX t FOR (n:A:B) ON EACH [n.a]",
                "full-text indexes on several labels are not supported",
            ),
            (
                "CREATE FULLTEXT INDEX t FOR ()-[r:T]-() ON EACH [r.a]",
                "full-text indexes on relationships are not supported",
            ),
            (
                "CREATE FULLTEXT INDEX t FOR (a)-[r:T]-(b) ON EACH [r.a]",
                "full-text indexes on relationships are not supported",
            ),
            (
                "CREATE FULLTEXT INDEX t FOR (n:L) ON EACH [m.a]",
                "index property must belong to the pattern variable",
            ),
        ] {
            assert_eq!(parse(source).unwrap_err().message, message, "{source}");
        }
        assert!(parse("CREATE FULLTEXT INDEX t FOR (n:L) ON EACH []").is_err());
        assert!(parse("CREATE FULLTEXT INDEX FOR (n:L) ON EACH [n.a]").is_err());
    }

    #[test]
    fn union_call_and_unwind() {
        let q = parse(
            "MATCH (a:A) RETURN a.x AS x UNION ALL MATCH (b:B) RETURN b.x AS x UNION RETURN 1 AS x",
        )
        .unwrap();
        assert_eq!(
            q.unions.iter().map(|(all, _)| *all).collect::<Vec<_>>(),
            vec![true, false]
        );
        let q = parse("call graph.pagerank($config) yield node AS `nó`, score where score > 0 return `nó`, score limit 10;").unwrap();
        let Clause::Call {
            name,
            yields,
            where_,
            ..
        } = &q.clauses[0]
        else {
            panic!()
        };
        assert_eq!(name, "graph.pagerank");
        assert_eq!(yields[0].alias, "nó");
        assert!(where_.is_some());
        assert!(parse("CALL db.labels()").is_ok());
        let q = parse(
            "UNWIND $rows AS row MERGE (c:Customer {entity_id: row.id}) SET c.name = row.name",
        )
        .unwrap();
        assert!(matches!(&q.clauses[0], Clause::Unwind { var, .. } if var == "row"));
    }

    #[test]
    fn delete_forms_and_errors_have_offsets() {
        let q = parse("MATCH (a)-[r:LINK]->(b) DELETE r, a DETACH DELETE b").unwrap();
        assert!(
            matches!(&q.clauses[1], Clause::Delete { detach: false, targets } if targets.len() == 2)
        );
        assert!(matches!(&q.clauses[2], Clause::Delete { detach: true, .. }));
        assert!(parse("DELETE").is_err());
        let e = parse("MATCH (c:Customer RETURN c").unwrap_err();
        assert!(e.offset > 0);
        assert!(parse("").is_err());
        assert!(parse("MATCH (a) WHERE a.x =~ 'x' RETURN a").is_ok());
    }

    // -- nesting limit -------------------------------------------------------

    #[test]
    fn nesting_up_to_64_levels_is_ok_and_65_is_an_error() {
        let ok = format!("RETURN {}1{}", "(".repeat(64), ")".repeat(64));
        assert!(parse(&ok).is_ok(), "64 levels of nesting should parse");

        let too_deep = format!("RETURN {}1{}", "(".repeat(65), ")".repeat(65));
        let e = parse(&too_deep).unwrap_err();
        assert_eq!(e.message, "nested deeper than 64 levels");

        // The same cap applies to a `count(...)` argument, not just bare parens.
        let nested_in_count = format!("RETURN count({}1{})", "(".repeat(65), ")".repeat(65));
        let e = parse(&nested_in_count).unwrap_err();
        assert_eq!(e.message, "nested deeper than 64 levels");
    }

    #[test]
    fn prefix_operator_chains_are_capped_instead_of_overflowing_the_stack() {
        // Each prefix operator recurses before the finished-subtree depth is checked.
        for op in ["- ", "NOT ", "+ ", "- +"] {
            let query = format!("RETURN {}x", op.repeat(20_000));
            let e = parse(&query).unwrap_err();
            assert_eq!(e.message, "nested deeper than 64 levels", "{op:?}");
        }
        let ok = format!("RETURN {}x", "NOT ".repeat(60));
        assert!(parse(&ok).is_ok());
    }

    #[test]
    fn nesting_shares_one_counter_across_parens_lists_and_maps() {
        // 30 parens + 30 lists, alternating = 60 levels total: under the cap.
        let under = format!("RETURN {}1{}", "([".repeat(30), "])".repeat(30));
        assert!(
            parse(&under).is_ok(),
            "60 alternating levels should still parse"
        );

        // 34 parens + 34 lists, alternating = 68 levels total: over the cap.
        // If parens and lists were tracked by separate counters this would
        // wrongly succeed (34 of each, neither alone over 64).
        let over = format!("RETURN {}1{}", "([".repeat(34), "])".repeat(34));
        let e = parse(&over).unwrap_err();
        assert_eq!(e.message, "nested deeper than 64 levels");
    }

    // -- expression depth budget (fix round 1: unbounded AND/OR chains) -----
    //
    // parse_and/parse_or build a left-associated Expr::And/Or chain in a
    // flat loop, so the *parser* never recurses deeply for a long chain -
    // but the *resulting Expr tree* does grow one level per extra term, and
    // the compiler-derived Drop/Clone/Debug/PartialEq for that tree recurses
    // once per level. A long enough chain overflows the stack when the
    // value is dropped, not while it is being parsed. MAX_EXPR_DEPTH bounds
    // the tree's depth directly: every extra AND/OR term and every bracket
    // level (parens/list/map/count(..)) draws from this one budget.

    fn and_chain(extra_terms: usize) -> String {
        format!("1{}", " AND 1".repeat(extra_terms))
    }

    fn or_chain(extra_terms: usize) -> String {
        format!("1{}", " OR 1".repeat(extra_terms))
    }

    #[test]
    fn and_chain_up_to_1023_extra_terms_is_ok_and_1024_is_an_error() {
        assert!(
            parse(&format!("RETURN {}", and_chain(1023))).is_ok(),
            "a leaf and 1023 AND nodes have depth 1024"
        );

        let e = parse(&format!("RETURN {}", and_chain(1024))).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");
    }

    #[test]
    fn or_chain_up_to_1023_extra_terms_is_ok_and_1024_is_an_error() {
        assert!(
            parse(&format!("RETURN {}", or_chain(1023))).is_ok(),
            "a leaf and 1023 OR nodes have depth 1024"
        );

        let e = parse(&format!("RETURN {}", or_chain(1024))).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");
    }

    #[test]
    fn and_subtree_cannot_hide_under_or_chain() {
        let prefix = format!("RETURN {}", and_chain(1023));
        assert!(parse(&prefix).is_ok());
        let query = format!("{prefix} OR 1");
        let e = parse(&query).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");
        assert_eq!(e.offset, prefix.len() + 1);
    }

    #[test]
    fn mixed_operators_and_wrappers_share_the_actual_subtree_depth() {
        let accepted = format!("RETURN count([{{k: NOT a.b = 1 AND {}}}])", and_chain(1016));
        assert!(parse(&accepted).is_ok());
        let rejected = format!("RETURN count([{{k: NOT a.b = 1 AND {}}}])", and_chain(1017));
        let e = parse(&rejected).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");

        // A completed deep term must count when a later OR wraps it.
        let query = format!("RETURN {} OR 1", and_chain(1023));
        let e = parse(&query).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");
    }

    #[test]
    fn independent_siblings_do_not_accumulate_depth() {
        let chain = and_chain(1023);
        let query = format!("RETURN {chain}, {chain}");
        assert!(parse(&query).is_ok());
    }

    #[test]
    fn very_long_and_or_chains_are_refused_quickly_without_crashing() {
        // 200,000 extra terms is far beyond MAX_EXPR_DEPTH. This must return
        // Err (never panic, never hang) almost immediately - the parser has
        // to give up within about 1024 iterations, long before it would ever
        // build anything close to a 200,000-deep tree, since the crash the
        // reviewer found happens when a deep-enough tree is *dropped*, not
        // while it is being assembled.
        let e = parse(&format!("RETURN {}", and_chain(200_000))).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");

        let e = parse(&format!("RETURN {}", or_chain(200_000))).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");

        // The first OR must reject the completed AND subtree before a long
        // continuation can grow a deeper tree.
        let mixed = format!("RETURN {}{}", and_chain(1023), " OR 1".repeat(200_000));
        let e = parse(&mixed).unwrap_err();
        assert_eq!(e.message, "expression nested deeper than 1024 levels");
    }

    #[test]
    fn and_chain_inside_parentheses_shares_the_expression_depth_budget() {
        // 64 levels of parens is fine on its own (a separate, smaller cap -
        // see the bracket-nesting tests above). Wrapped around a chain long
        // enough that 64 + the chain's extra terms exceeds 1024, the whole
        // thing must be refused: parens and AND terms draw from the same
        // 1024-level budget, not two independent ones.
        let opens = "(".repeat(64);
        let closes = ")".repeat(64);

        let short = format!("RETURN {opens}{}{closes}", and_chain(100));
        assert!(
            parse(&short).is_ok(),
            "64 parens + 100 extra AND terms (164 total) should still parse"
        );

        let long = format!("RETURN {opens}{}{closes}", and_chain(1000));
        let e = parse(&long).unwrap_err();
        assert_eq!(
            e.message, "expression nested deeper than 1024 levels",
            "64 parens + 1000 extra AND terms (1064 total) must be refused"
        );
    }

    // -- lexer-level errors, surfaced through parse -------------------------

    #[test]
    fn unterminated_string_is_an_error() {
        assert!(parse("RETURN 'abc").is_err());
        assert!(parse("RETURN \"abc").is_err());
    }

    #[test]
    fn invalid_escape_sequence_is_an_error() {
        let e = parse("RETURN 'a\\qb'").unwrap_err();
        assert!(e.message.contains("escape"), "{}", e.message);
    }

    #[test]
    fn unterminated_backtick_identifier_is_an_error() {
        assert!(parse("MATCH (`abc) RETURN 1").is_err());
    }

    #[test]
    fn unexpected_character_is_an_error() {
        assert!(parse("RETURN @").is_err());
    }

    #[test]
    fn float_literal_boundaries() {
        for source in ["RETURN 1e309", "RETURN -1e309", "RETURN 1.9e308"] {
            assert!(parse(source).is_err(), "{source}");
        }
        let query = parse("RETURN 1e308, -1e308, 0.0, 1e-308").unwrap();
        let Clause::Return(Projection { items, .. }) = &query.clauses[0] else {
            panic!()
        };
        for item in items {
            let Expr::Literal(Value::Float(f)) = item.expr else {
                panic!()
            };
            assert!(f.is_finite());
        }
    }
    #[test]
    fn signed_integer_literal_boundaries() {
        for source in [
            "RETURN -9223372036854775808",
            "RETURN - 9223372036854775808",
            "RETURN -0009223372036854775808",
        ] {
            let query = parse(source).unwrap();
            let Clause::Return(Projection { items, .. }) = &query.clauses[0] else {
                panic!()
            };
            assert_eq!(items[0].expr, Expr::Literal(Value::Int(i64::MIN)));
        }
        for source in [
            "RETURN 9223372036854775808",
            "RETURN 0009223372036854775808",
            "RETURN -9223372036854775809",
            "RETURN - 0009223372036854775809",
        ] {
            assert!(parse(source).is_err(), "{source}");
        }
        let query = parse("RETURN 9223372036854775807").unwrap();
        let Clause::Return(Projection { items, .. }) = &query.clauses[0] else {
            panic!()
        };
        assert_eq!(items[0].expr, Expr::Literal(Value::Int(i64::MAX)));
    }

    #[test]
    fn integer_literal_out_of_range_is_an_error() {
        assert!(parse("RETURN 99999999999999999999").is_err());
    }

    #[test]
    fn backtick_quoted_identifier_is_never_a_keyword() {
        let q = parse("MATCH (`match`:Customer) RETURN `match`.name").unwrap();
        let Clause::Match { patterns, .. } = &q.clauses[0] else {
            panic!()
        };
        assert_eq!(patterns[0].start.var.as_deref(), Some("match"));
    }

    // -- generic syntax errors, not "not supported yet" ---------------------

    #[test]
    fn garbage_top_level_keyword_is_an_error() {
        assert!(parse("FOOBAR").is_err());
    }

    #[test]
    fn detach_without_delete_is_an_error() {
        assert!(parse("MATCH (c) DETACH RETURN c").is_err());
    }

    #[test]
    fn unwind_without_as_is_an_error() {
        assert!(parse("UNWIND [1, 2] row").is_err());
    }

    #[test]
    fn semicolon_followed_by_more_tokens_is_an_error() {
        // query := clause+ [';'] allows exactly one trailing ';', not one per clause.
        assert!(parse("RETURN 1; RETURN 2").is_err());
    }

    #[test]
    fn trailing_semicolon_is_allowed() {
        assert!(parse("RETURN 1;").is_ok());
    }

    #[test]
    fn empty_and_labelless_node_patterns_parse_structurally() {
        let q = parse("CREATE ()").unwrap();
        assert_eq!(
            q.clauses,
            vec![Clause::Create(vec![Pattern {
                path: None,
                shortest: None,
                start: NodePat {
                    var: None,
                    labels: vec![],
                    props: vec![],
                    map: false,
                },
                hops: vec![],
            }])]
        );
        assert!(parse("MATCH (c) RETURN c").is_ok());
    }

    // -- fuzz-style: never panic, on any prefix of any query used above -----

    #[test]
    fn never_panics_on_any_prefix_of_every_test_query() {
        let queries = [
            "CREATE (c:Customer {entity_id: 'c1', name: \"Ana\"})",
            "merge (c:Customer {entity_id: $id}) set c.name = $name, c.age = 30",
            "MATCH (c:Customer)-[:WORKS_AT]->(e:Company) WHERE c.name = 'Ana' AND e.name <> 'X' RETURN c.name, e.name AS company LIMIT 5",
            "MATCH (e:Company)<-[r:WORKS_AT]-(c:Customer) RETURN count(*)",
            "UNWIND $rows AS row MERGE (c:Customer {entity_id: row.id}) SET c.name = row.name",
            "MATCH (c:Customer {entity_id: 'c1'}) DETACH DELETE c",
            "RETURN -1.5, true, null, [1, 'a'], {k: 2}",
            "MATCH (a)-[:T*1..3]->(b) RETURN a",
            "OPTIONAL MATCH (c:Customer) RETURN c",
            "MATCH (c:Cliente {entity_id: 'joão'}) RETURN c.nome, `estado-civil`",
            "RETURN 'unterminated",
            "RETURN `unterminated",
            "RETURN 'bad \\escape'",
            "MATCH p = (a:A)-[r:X|Y*1..3]-(b) WHERE a.x STARTS WITH 'q' WITH a, count(*) AS n ORDER BY n DESC LIMIT 3 RETURN a {.name, n: n}",
            "RETURN CASE WHEN 1 < 2 THEN [x IN range(1, 3) WHERE x > 1 | x * 2] ELSE reduce(s = 0, y IN [1] | s + y) END",
            "MERGE (n:L {entity_id: 'x'}) ON CREATE SET n.a = 1 ON MATCH SET n += {b: 2} REMOVE n.c",
            "CREATE INDEX idx IF NOT EXISTS FOR (n:L) ON (n.p)",
        ];
        for q in queries {
            let mut boundaries: Vec<usize> = q.char_indices().map(|(i, _)| i).collect();
            boundaries.push(q.len());
            for end in boundaries {
                let prefix = &q[..end];
                let outcome = std::panic::catch_unwind(|| parse(prefix));
                assert!(
                    outcome.is_ok(),
                    "parse panicked on prefix {prefix:?} of {q:?}"
                );
            }
        }
    }
}
