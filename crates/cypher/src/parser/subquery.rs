//! `EXISTS { }`, `COUNT { }`, `COLLECT { }`, `CALL { }`, pattern comprehensions and
//! `shortestPath`: all of them parse to a nested [`Query`].

use super::*;

/// Subqueries may nest this deep: each level recurses through the whole executor.
pub const MAX_SUBQUERY_NESTING: usize = 8;

/// The path variable of `shortestPath(...)` used as an expression.
pub(crate) const PATH_VAR: &str = " path";

impl Parser<'_> {
    /// `EXISTS`, `COUNT` or `COLLECT` before a `{` that opens a subquery. A variable of that
    /// name may also start a map projection: `count {.a, b: 1, c}`.
    pub(super) fn subquery_kind(&self, name: &str) -> Option<SubqueryKind> {
        let kind = match name {
            "EXISTS" => SubqueryKind::Exists,
            "COUNT" => SubqueryKind::Count,
            "COLLECT" => SubqueryKind::Collect,
            _ => return None,
        };
        let opens = self.peek_at(1) == Some(&Tok::LBrace)
            && match self.peek_at(2) {
                Some(Tok::LParen) => true,
                Some(Tok::Ident(_) | Tok::QuotedIdent(_)) => !matches!(
                    self.peek_at(3),
                    Some(Tok::Colon | Tok::Comma | Tok::RBrace) | None
                ),
                _ => false,
            };
        opens.then_some(kind)
    }

    /// `KIND { [MATCH] pattern [, pattern] [WHERE expr] }` or `KIND { read clauses }`.
    pub(super) fn parse_subquery_expr(
        &mut self,
        start: usize,
        kind: SubqueryKind,
    ) -> Result<ParsedExpr, ParseError> {
        self.advance(); // the keyword
        self.nested_expr(start, kind, |p| {
            p.expect(Tok::LBrace, "'{'")?;
            // A path variable or a node: a pattern without its MATCH.
            let bare = p.check(&Tok::LParen) || p.peek_at(1) == Some(&Tok::Eq);
            let query = if bare {
                Query {
                    clauses: vec![p.parse_match_body(false)?],
                    unions: vec![],
                }
            } else {
                p.parse_reading_body()?
            };
            p.expect(Tok::RBrace, "'}'")?;
            Ok(query)
        })
    }

    /// `CALL { ... }` and `CALL (x, y) { ... }`, the cursor after `CALL`.
    pub(super) fn parse_call_subquery(&mut self) -> Result<Clause, ParseError> {
        let mut imports = Imports::With;
        if self.check(&Tok::LParen) {
            self.advance();
            if self.check(&Tok::Star) {
                self.advance();
                imports = Imports::All;
            } else {
                let mut names = vec![];
                while !self.check(&Tok::RParen) {
                    names.push(self.expect_ident("a variable to import")?);
                    if !self.check(&Tok::Comma) {
                        break;
                    }
                    self.advance();
                }
                imports = Imports::Names(names);
            }
            self.expect(Tok::RParen, "')'")?;
        }
        let query = self.deeper(|p| {
            p.expect(Tok::LBrace, "'{'")?;
            let query = p.parse_union()?;
            p.expect(Tok::RBrace, "'}'")?;
            Ok(query)
        })?;
        let batches = if self.check_keyword("IN") {
            Some(self.parse_batches()?)
        } else {
            None
        };
        Ok(Clause::Subquery {
            imports,
            query,
            batches,
        })
    }

    /// `IN TRANSACTIONS [OF n ROWS] [ON ERROR FAIL|CONTINUE|BREAK] [REPORT STATUS AS s]`.
    fn parse_batches(&mut self) -> Result<Batches, ParseError> {
        self.expect_keyword("IN")?;
        self.expect_keyword("TRANSACTIONS")?;
        let (mut rows, mut on_error, mut status) = (None, None, None);
        loop {
            let at = self.current_span().0;
            if rows.is_none() && self.eat_keyword("OF") {
                rows = Some(self.parse_expr()?);
                if !self.eat_keyword("ROW") {
                    self.expect_keyword("ROWS")?;
                }
            } else if on_error.is_none() && self.check_keyword("ON") {
                self.advance();
                self.expect_keyword("ERROR")?;
                on_error = Some(if self.eat_keyword("CONTINUE") {
                    OnError::Continue
                } else if self.eat_keyword("BREAK") {
                    OnError::Break
                } else {
                    self.expect_keyword("FAIL")?;
                    OnError::Fail
                });
            } else if status.is_none() && self.eat_keyword("REPORT") {
                self.expect_keyword("STATUS")?;
                self.expect_keyword("AS")?;
                status = Some((at, self.expect_ident("a variable")?));
            } else {
                break;
            }
        }
        let on_error = on_error.unwrap_or(OnError::Fail);
        if let (OnError::Fail, Some((at, _))) = (on_error, &status) {
            return Err(self.error_at(
                *at,
                "REPORT STATUS needs ON ERROR CONTINUE or ON ERROR BREAK",
            ));
        }
        Ok(Batches {
            rows,
            on_error,
            status: status.map(|(_, name)| name),
        })
    }

    /// `FOREACH (x IN list | writes)`: `CALL (*) { UNWIND list AS x writes }`, which returns
    /// nothing and so keeps the row.
    pub(super) fn parse_foreach(&mut self) -> Result<Clause, ParseError> {
        self.advance();
        let query = self.deeper(|p| {
            p.expect(Tok::LParen, "'('")?;
            let var = p.expect_ident("a variable")?;
            p.expect_keyword("IN")?;
            let expr = p.parse_expr()?;
            p.expect(Tok::Pipe, "'|'")?;
            let mut clauses = vec![Clause::Unwind { expr, var }];
            while !p.check(&Tok::RParen) {
                let at = p.current_span().0;
                let nested = p.check_keyword("FOREACH");
                let clause = p.parse_clause()?;
                if !nested && !clause.writes() {
                    return Err(p.error_at(
                        at,
                        "FOREACH only takes CREATE, MERGE, SET, REMOVE, DELETE and FOREACH",
                    ));
                }
                clauses.push(clause);
            }
            if clauses.len() == 1 {
                return Err(p.error_here("expected a write in FOREACH"));
            }
            p.expect(Tok::RParen, "')'")?;
            Ok(Query {
                clauses,
                unions: vec![],
            })
        })?;
        Ok(Clause::Subquery {
            imports: Imports::All,
            query,
            batches: None,
        })
    }

    /// Whether the list at the cursor is `[pattern [WHERE expr] | expr]`: it starts as a pattern
    /// and has a `|` or `WHERE` of its own. Looks at tokens only, so nesting stays linear.
    pub(super) fn at_pattern_comprehension(&self) -> bool {
        let named = matches!(self.peek_at(1), Some(Tok::Ident(_) | Tok::QuotedIdent(_)))
            && self.peek_at(2) == Some(&Tok::Eq)
            && self.peek_at(3) == Some(&Tok::LParen);
        if !named && self.peek_at(1) != Some(&Tok::LParen) {
            return false;
        }
        let mut open = 0usize;
        for token in &self.toks[self.pos + 1..] {
            match &token.tok {
                Tok::LParen | Tok::LBracket | Tok::LBrace => open += 1,
                Tok::RParen | Tok::RBracket | Tok::RBrace if open == 0 => return false,
                Tok::RParen | Tok::RBracket | Tok::RBrace => open -= 1,
                Tok::Comma if open == 0 => return false,
                Tok::Pipe if open == 0 => return true,
                Tok::Ident(word) if open == 0 && word.eq_ignore_ascii_case("WHERE") => return true,
                _ => {}
            }
        }
        false
    }

    /// `[p = (a)-[:T]->(b) WHERE expr | expr]`: the values a `MATCH ... RETURN` collects.
    pub(super) fn parse_pattern_comprehension(
        &mut self,
        start: usize,
    ) -> Result<ParsedExpr, ParseError> {
        self.nested_expr(start, SubqueryKind::Collect, |p| {
            p.expect(Tok::LBracket, "'['")?;
            let pattern = p.parse_pattern()?;
            if pattern.hops.is_empty() {
                return Err(p.error_at(start, "a pattern comprehension needs a relationship"));
            }
            let where_ = if p.eat_keyword("WHERE") {
                Some(p.parse_expr()?)
            } else {
                None
            };
            p.expect(Tok::Pipe, "'|'")?;
            let value = p.parse_expr()?;
            if value.has_aggregate() {
                return Err(p.error_at(start, "a pattern comprehension cannot aggregate"));
            }
            p.expect(Tok::RBracket, "']'")?;
            Ok(collected(pattern, where_, value))
        })
    }

    /// `shortestPath(pattern)` (a path or null) or `allShortestPaths(pattern)` (a list of paths)
    /// as an expression, the cursor at `(`.
    pub(super) fn parse_shortest_expr(
        &mut self,
        start: usize,
        shortest: Shortest,
    ) -> Result<ParsedExpr, ParseError> {
        let found = self.nested_expr(start, SubqueryKind::Collect, |p| {
            let mut pattern = p.parse_shortest_pattern(shortest)?;
            pattern.path = Some(PATH_VAR.into());
            Ok(collected(pattern, None, Expr::Var(PATH_VAR.into())))
        })?;
        if shortest == Shortest::All {
            return Ok(found);
        }
        let first = Box::new(Expr::Literal(Value::Int(0)));
        self.wrap(
            &[found.depth],
            start,
            Expr::Index(Box::new(found.expr), first),
        )
    }

    /// `(node rel node)` after `shortestPath` or `allShortestPaths`.
    pub(super) fn parse_shortest_pattern(
        &mut self,
        shortest: Shortest,
    ) -> Result<Pattern, ParseError> {
        let at = self.current_span().0;
        self.with_nesting(|p| {
            p.expect(Tok::LParen, "'('")?;
            let mut pattern = p.parse_pattern()?;
            p.expect(Tok::RParen, "')'")?;
            if pattern.path.is_some() || pattern.shortest.is_some() || pattern.hops.len() != 1 {
                return Err(p.error_at(at, "shortestPath takes one relationship between two nodes"));
            }
            if pattern.hops[0].0.length.is_some_and(|(min, _)| min > 1) {
                return Err(p.error_at(at, "shortestPath needs a minimum length of 0 or 1"));
            }
            pattern.shortest = Some(shortest);
            Ok(pattern)
        })
    }

    /// The clauses of a subquery up to its `}`: read clauses only.
    fn parse_reading_body(&mut self) -> Result<Query, ParseError> {
        let at = self.current_span().0;
        let query = self.parse_union()?;
        let other = |clause: &&Clause| clause.writes() || matches!(clause, Clause::Call { .. });
        if query.deep_clauses().iter().any(other) {
            return Err(self.error_at(
                at,
                "EXISTS, COUNT and COLLECT only take MATCH, UNWIND, WITH, RETURN and CALL { }: no writes and no procedures",
            ));
        }
        Ok(query)
    }

    /// Parses a nested query into a subquery expression whose depth counts the expressions
    /// inside it.
    fn nested_expr(
        &mut self,
        start: usize,
        kind: SubqueryKind,
        body: impl FnOnce(&mut Self) -> Result<Query, ParseError>,
    ) -> Result<ParsedExpr, ParseError> {
        ask(self.room, PART_BYTES, true, start)?;
        let outside = std::mem::take(&mut self.deepest);
        let query = self.deeper(body)?;
        let inside = std::mem::replace(&mut self.deepest, outside);
        self.wrap(
            &[inside],
            start,
            Expr::Subquery {
                kind,
                id: SubqueryId(start),
                query: Box::new(query),
            },
        )
    }

    fn deeper<T>(
        &mut self,
        body: impl FnOnce(&mut Self) -> Result<T, ParseError>,
    ) -> Result<T, ParseError> {
        if self.subqueries >= MAX_SUBQUERY_NESTING {
            return Err(self.error_here(format!(
                "subqueries nested deeper than {MAX_SUBQUERY_NESTING} levels"
            )));
        }
        self.subqueries += 1;
        let result = self.with_nesting(body);
        self.subqueries -= 1;
        result
    }
}

/// `MATCH pattern WHERE where_ RETURN value`.
fn collected(pattern: Pattern, where_: Option<Expr>, value: Expr) -> Query {
    Query {
        clauses: vec![
            Clause::Match {
                optional: false,
                patterns: vec![pattern],
                where_,
            },
            Clause::Return(Projection {
                distinct: false,
                star: false,
                items: vec![ReturnItem {
                    expr: value,
                    alias: Some(" value".into()),
                    text: String::new(),
                }],
                order: vec![],
                skip: None,
                limit: None,
                where_: None,
            }),
        ],
        unions: vec![],
    }
}
