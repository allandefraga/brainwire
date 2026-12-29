//! Tokenizer for the Cypher subset (spec 3.1). `tokenize` makes a single,
//! non-recursive pass over the source and returns the full token stream up
//! front, so it cannot overflow the stack no matter how long or how
//! repetitive the input is (nesting limits are a parser concern; see
//! `parser::MAX_NESTING`). Every offset in a `Spanned` and in a `ParseError`
//! it produces lands on a `char` boundary of the original source, since it
//! only ever slices at positions handed back by `CharIndices` or at
//! `src.len()`.
//!
//! Keywords are not their own token kind: `MATCH`, `AND`, `count` and so on
//! all come back as `Tok::Ident`, and the parser compares their text
//! case-insensitively wherever a keyword is expected. That mirrors the
//! grammar, where the same word is a keyword in one position and a plain
//! identifier in another (`count` is a variable unless immediately followed
//! by `(`). A backtick-quoted identifier is never a keyword, whatever text it
//! holds, so it gets its own token kind (`QuotedIdent`).

use crate::parser::{ask, ParseError, Room};

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Tok {
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Colon,
    Comma,
    Dot,
    Dollar,
    Semicolon,
    Star,
    Minus,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    /// `->`
    Arrow,
    /// `<-`
    LArrow,
    Plus,
    /// `+=`
    PlusEq,
    Slash,
    Percent,
    Caret,
    Pipe,
    /// `..`
    DotDot,
    /// `=~`
    RegexMatch,
    /// A bare identifier: letters/digits/`_`, starting with a letter or `_`.
    Ident(String),
    /// A backtick-quoted identifier; its text is never treated as a keyword.
    QuotedIdent(String),
    Int(i64),
    /// Magnitude 2^63: valid only immediately after a unary minus.
    MinIntMagnitude,
    Float(f64),
    Str(String),
    /// Sentinel end-of-input token; `start == end == source.len()`.
    Eof,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Spanned {
    pub tok: Tok,
    pub start: usize,
    pub end: usize,
}

/// The statements of `src`, which `;` separates, without the comments around them.
pub fn statements(src: &str) -> Result<Vec<&str>, ParseError> {
    let (mut all, mut open) = (vec![], None);
    for token in tokenize(src)? {
        if !matches!(token.tok, Tok::Semicolon | Tok::Eof) {
            open = Some((open.map_or(token.start, |(from, _)| from), token.end));
        } else if let Some((from, to)) = open.take() {
            all.push(&src[from..to]);
        }
    }
    Ok(all)
}

/// Scans `src` into a flat token stream, always ending with one `Tok::Eof`.
pub(crate) fn tokenize(src: &str) -> Result<Vec<Spanned>, ParseError> {
    tokenize_within(src, &mut |_, _| true)
}

/// [`tokenize`] that asks `room` before it takes memory; see `parser::parse_within`.
pub(crate) fn tokenize_within(src: &str, room: Room<'_>) -> Result<Vec<Spanned>, ParseError> {
    // Names and strings are copies of the text.
    ask(room, src.len(), false, 0)?;
    let mut out: Vec<Spanned> = Vec::new();
    scan(src, |token| {
        if out.len() == out.capacity() {
            let more = out.capacity().max(64);
            let bytes = more * std::mem::size_of::<Spanned>();
            ask(room, bytes, false, token.start)?;
            out.reserve_exact(more);
        }
        out.push(token);
        Ok(())
    })?;
    Ok(out)
}

/// Shows every token [`tokenize`] would give, without keeping them.
pub(crate) fn each_token(src: &str, mut see: impl FnMut(&Tok)) -> Result<(), ParseError> {
    scan(src, |token| {
        see(&token.tok);
        Ok(())
    })
}

fn scan(
    src: &str,
    mut each: impl FnMut(Spanned) -> Result<(), ParseError>,
) -> Result<(), ParseError> {
    let mut lx = Lexer {
        src,
        iter: src.char_indices().peekable(),
    };
    loop {
        lx.skip_trivia();
        let start = lx.offset();
        let Some((_, c)) = lx.peek() else {
            return each(Spanned {
                tok: Tok::Eof,
                start,
                end: start,
            });
        };
        each(lx.scan_token(c, start)?)?;
    }
}

struct Lexer<'a> {
    src: &'a str,
    iter: std::iter::Peekable<std::str::CharIndices<'a>>,
}

impl<'a> Lexer<'a> {
    fn peek(&mut self) -> Option<(usize, char)> {
        self.iter.peek().copied()
    }

    fn peek_char(&mut self) -> Option<char> {
        self.iter.peek().map(|&(_, c)| c)
    }

    fn bump(&mut self) -> Option<(usize, char)> {
        self.iter.next()
    }

    /// Byte offset of the next unconsumed character, or `src.len()` at the end.
    /// Always a char boundary: either a `CharIndices` offset or the source length.
    fn offset(&mut self) -> usize {
        match self.iter.peek() {
            Some(&(i, _)) => i,
            None => self.src.len(),
        }
    }

    fn skip_trivia(&mut self) {
        loop {
            match self.peek_char() {
                Some(c) if c.is_whitespace() => {
                    self.bump();
                }
                Some('/') => {
                    let mut lookahead = self.iter.clone();
                    lookahead.next();
                    if matches!(lookahead.peek(), Some((_, '/'))) {
                        self.bump(); // first '/'
                        self.bump(); // second '/'
                        loop {
                            match self.peek_char() {
                                None | Some('\n') => break,
                                Some(_) => {
                                    self.bump();
                                }
                            }
                        }
                    } else {
                        // A lone '/' is not trivia; leave it for scan_token,
                        // which reports it as an unexpected character.
                        return;
                    }
                }
                _ => return,
            }
        }
    }

    fn scan_token(&mut self, c: char, start: usize) -> Result<Spanned, ParseError> {
        let one = |tok: Tok| Spanned {
            tok,
            start,
            end: start + 1,
        };
        match c {
            '(' => {
                self.bump();
                Ok(one(Tok::LParen))
            }
            ')' => {
                self.bump();
                Ok(one(Tok::RParen))
            }
            '[' => {
                self.bump();
                Ok(one(Tok::LBracket))
            }
            ']' => {
                self.bump();
                Ok(one(Tok::RBracket))
            }
            '{' => {
                self.bump();
                Ok(one(Tok::LBrace))
            }
            '}' => {
                self.bump();
                Ok(one(Tok::RBrace))
            }
            ':' => {
                self.bump();
                Ok(one(Tok::Colon))
            }
            ',' => {
                self.bump();
                Ok(one(Tok::Comma))
            }
            '.' => {
                self.bump();
                if let Some((i, '.')) = self.peek() {
                    self.bump();
                    return Ok(Spanned {
                        tok: Tok::DotDot,
                        start,
                        end: i + 1,
                    });
                }
                if matches!(self.peek(), Some((_, c)) if c.is_ascii_digit()) {
                    return self.scan_number(start);
                }
                Ok(one(Tok::Dot))
            }
            '+' => {
                self.bump();
                if let Some((i, '=')) = self.peek() {
                    self.bump();
                    return Ok(Spanned {
                        tok: Tok::PlusEq,
                        start,
                        end: i + 1,
                    });
                }
                Ok(one(Tok::Plus))
            }
            '/' => {
                self.bump();
                Ok(one(Tok::Slash))
            }
            '%' => {
                self.bump();
                Ok(one(Tok::Percent))
            }
            '^' => {
                self.bump();
                Ok(one(Tok::Caret))
            }
            '|' => {
                self.bump();
                Ok(one(Tok::Pipe))
            }
            '!' => {
                self.bump();
                match self.peek() {
                    Some((i, '=')) => {
                        self.bump();
                        Ok(Spanned {
                            tok: Tok::Ne,
                            start,
                            end: i + 1,
                        })
                    }
                    _ => Err(ParseError {
                        message: "unexpected character '!'".into(),
                        offset: start,
                    }),
                }
            }
            '$' => {
                self.bump();
                Ok(one(Tok::Dollar))
            }
            ';' => {
                self.bump();
                Ok(one(Tok::Semicolon))
            }
            '*' => {
                self.bump();
                Ok(one(Tok::Star))
            }
            '=' => {
                self.bump();
                if let Some((i, '~')) = self.peek() {
                    self.bump();
                    return Ok(Spanned {
                        tok: Tok::RegexMatch,
                        start,
                        end: i + 1,
                    });
                }
                Ok(one(Tok::Eq))
            }
            '-' => {
                self.bump();
                if matches!(self.peek(), Some((_, '>'))) {
                    let (i, _) = self.bump().expect("peeked");
                    Ok(Spanned {
                        tok: Tok::Arrow,
                        start,
                        end: i + 1,
                    })
                } else {
                    Ok(one(Tok::Minus))
                }
            }
            '<' => {
                self.bump();
                match self.peek() {
                    Some((i, '=')) => {
                        self.bump();
                        Ok(Spanned {
                            tok: Tok::Le,
                            start,
                            end: i + 1,
                        })
                    }
                    Some((i, '-')) => {
                        self.bump();
                        Ok(Spanned {
                            tok: Tok::LArrow,
                            start,
                            end: i + 1,
                        })
                    }
                    Some((i, '>')) => {
                        self.bump();
                        Ok(Spanned {
                            tok: Tok::Ne,
                            start,
                            end: i + 1,
                        })
                    }
                    _ => Ok(one(Tok::Lt)),
                }
            }
            '>' => {
                self.bump();
                match self.peek() {
                    Some((i, '=')) => {
                        self.bump();
                        Ok(Spanned {
                            tok: Tok::Ge,
                            start,
                            end: i + 1,
                        })
                    }
                    _ => Ok(one(Tok::Gt)),
                }
            }
            '\'' | '"' => self.scan_string(start, c),
            '`' => self.scan_quoted_ident(start),
            d if d.is_ascii_digit() => self.scan_number(start),
            c if is_ident_start(c) => Ok(self.scan_ident(start)),
            other => Err(ParseError {
                message: format!("unexpected character '{other}'"),
                offset: start,
            }),
        }
    }

    fn scan_string(&mut self, start: usize, quote: char) -> Result<Spanned, ParseError> {
        self.bump(); // opening quote
        let mut value = String::new();
        loop {
            match self.bump() {
                None => {
                    return Err(ParseError {
                        message: "unterminated string".into(),
                        offset: start,
                    });
                }
                Some((i, c)) if c == quote => {
                    return Ok(Spanned {
                        tok: Tok::Str(value),
                        start,
                        end: i + 1,
                    });
                }
                Some((bs, '\\')) => match self.bump() {
                    None => {
                        return Err(ParseError {
                            message: "unterminated string".into(),
                            offset: start,
                        });
                    }
                    Some((_, '\\')) => value.push('\\'),
                    Some((_, '\'')) => value.push('\''),
                    Some((_, '"')) => value.push('"'),
                    Some((_, 'n')) => value.push('\n'),
                    Some((_, 't')) => value.push('\t'),
                    Some((_, 'r')) => value.push('\r'),
                    Some((_, 'b')) => value.push('\u{8}'),
                    Some((_, 'f')) => value.push('\u{c}'),
                    Some((_, 'u')) => {
                        let invalid = || ParseError {
                            message: "invalid \\u escape".into(),
                            offset: bs,
                        };
                        let mut code = self.hex4().ok_or_else(invalid)?;
                        // A UTF-16 surrogate pair (`\uD83D\uDE00`) is one code point.
                        if (0xD800..0xDC00).contains(&code) {
                            let low = (self.bump().map(|(_, c)| c) == Some('\\')
                                && self.bump().map(|(_, c)| c) == Some('u'))
                            .then(|| self.hex4())
                            .flatten()
                            .filter(|low| (0xDC00..0xE000).contains(low))
                            .ok_or_else(invalid)?;
                            code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                        }
                        value.push(char::from_u32(code).ok_or_else(invalid)?);
                    }
                    Some((_, other)) => {
                        return Err(ParseError {
                            message: format!("invalid escape sequence \\{other}"),
                            offset: bs,
                        });
                    }
                },
                Some((_, c)) => value.push(c),
            }
        }
    }

    /// Four hex digits as a number.
    fn hex4(&mut self) -> Option<u32> {
        (0..4).try_fold(0u32, |code, _| {
            Some(code * 16 + self.bump()?.1.to_digit(16)?)
        })
    }

    fn scan_quoted_ident(&mut self, start: usize) -> Result<Spanned, ParseError> {
        self.bump(); // opening backtick
        let mut value = String::new();
        loop {
            match self.bump() {
                None => {
                    return Err(ParseError {
                        message: "unterminated identifier".into(),
                        offset: start,
                    });
                }
                // A doubled backtick is one literal backtick inside the name.
                Some((_, '`')) if matches!(self.peek(), Some((_, '`'))) => {
                    self.bump();
                    value.push('`');
                }
                Some((i, '`')) => {
                    return Ok(Spanned {
                        tok: Tok::QuotedIdent(value),
                        start,
                        end: i + 1,
                    });
                }
                Some((_, c)) => value.push(c),
            }
        }
    }

    fn scan_ident(&mut self, start: usize) -> Spanned {
        let mut end = start;
        while let Some((i, c)) = self.peek() {
            if is_ident_continue(c) {
                end = i + c.len_utf8();
                self.bump();
            } else {
                break;
            }
        }
        Spanned {
            tok: Tok::Ident(self.src[start..end].to_string()),
            start,
            end,
        }
    }

    fn scan_number(&mut self, start: usize) -> Result<Spanned, ParseError> {
        let mut end = start;
        // `.5`: the caller consumed the point.
        let mut is_float = self.src[start..].starts_with('.');

        if let Some(radix) = match self.src.get(start..start + 2) {
            Some("0x" | "0X") => Some(16),
            Some("0o" | "0O") => Some(8),
            _ => None,
        } {
            return self.scan_radix(start, radix);
        }

        while let Some((i, c)) = self.peek() {
            if c.is_ascii_digit() {
                end = i + 1;
                self.bump();
            } else {
                break;
            }
        }

        // Fractional part: a '.' counts only when followed by a digit, so
        // `1.` and the two dots of a `1..3` range are left alone.
        if !is_float && matches!(self.peek(), Some((_, '.'))) {
            let mut lookahead = self.iter.clone();
            lookahead.next();
            if matches!(lookahead.peek(), Some((_, c)) if c.is_ascii_digit()) {
                is_float = true;
                self.bump(); // '.'
                while let Some((i, c)) = self.peek() {
                    if c.is_ascii_digit() {
                        end = i + 1;
                        self.bump();
                    } else {
                        break;
                    }
                }
            }
        }

        // Exponent: `[eE] [+-]? digit+`, only consumed once a digit is confirmed.
        if matches!(self.peek(), Some((_, 'e' | 'E'))) {
            let mut lookahead = self.iter.clone();
            lookahead.next();
            if matches!(lookahead.peek(), Some((_, '+' | '-'))) {
                lookahead.next();
            }
            if matches!(lookahead.peek(), Some((_, c)) if c.is_ascii_digit()) {
                is_float = true;
                self.bump(); // 'e'/'E'
                if matches!(self.peek(), Some((_, '+' | '-'))) {
                    self.bump();
                }
                while let Some((i, c)) = self.peek() {
                    if c.is_ascii_digit() {
                        end = i + 1;
                        self.bump();
                    } else {
                        break;
                    }
                }
            }
        }

        let text = &self.src[start..end];
        if is_float {
            let value: f64 = text.parse().map_err(|_| ParseError {
                message: format!("invalid float literal '{text}'"),
                offset: start,
            })?;
            if !value.is_finite() {
                return Err(ParseError {
                    message: format!("float literal '{text}' out of range"),
                    offset: start,
                });
            }
            Ok(Spanned {
                tok: Tok::Float(value),
                start,
                end,
            })
        } else {
            // Keep the one extra negative magnitude until the parser sees its sign.
            // Trimming zeros preserves decimal literals with leading zeroes.
            let tok = if text.trim_start_matches('0') == "9223372036854775808" {
                Tok::MinIntMagnitude
            } else {
                Tok::Int(text.parse().map_err(|_| ParseError {
                    message: format!("integer literal '{text}' out of range"),
                    offset: start,
                })?)
            };
            Ok(Spanned { tok, start, end })
        }
    }

    /// `0x1F` and `0o17`: everything up to the next non-word character is the literal.
    fn scan_radix(&mut self, start: usize, radix: u32) -> Result<Spanned, ParseError> {
        let mut end = start;
        while let Some((i, c)) = self.peek() {
            if !is_ident_continue(c) {
                break;
            }
            end = i + c.len_utf8();
            self.bump();
        }
        let text = &self.src[start..end];
        let digits = &text[2..];
        let error = |what: &str| ParseError {
            message: format!("{what} '{text}'"),
            offset: start,
        };
        if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
            return Err(error("invalid integer literal"));
        }
        let tok = match u64::from_str_radix(digits, radix) {
            Ok(n) if n == 1 << 63 => Tok::MinIntMagnitude,
            Ok(n) => Tok::Int(i64::try_from(n).map_err(|_| error("integer literal out of range"))?),
            Err(_) => return Err(error("integer literal out of range")),
        };
        Ok(Spanned { tok, start, end })
    }
}

fn is_ident_start(c: char) -> bool {
    c.is_alphabetic() || c == '_'
}

fn is_ident_continue(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn float_literal_overflow_is_rejected() {
        for source in ["1e309", "-1e309", "1.9e308"] {
            assert!(tokenize(source).is_err(), "{source}");
        }
        assert!(tokenize("1e308").is_ok());
    }
    #[test]
    fn unicode_escapes_join_surrogate_pairs_and_reject_lone_halves() {
        let text = |source: &str| match tokenize(source).unwrap().remove(0).tok {
            Tok::Str(s) => s,
            other => panic!("{other:?}"),
        };
        assert_eq!(text(r"'\uD83D\uDE00'"), "\u{1F600}");
        assert_eq!(text(r"'a\u00e9\uD83D\uDE00b'"), "a\u{e9}\u{1F600}b");
        for lone in [
            r"'\uD800'",
            r"'\uDC00'",
            r"'\uD83D'",
            r"'\uD83Dx'",
            r"'\uD83D\u0041'",
            r"'\uD83D\uD83D'",
        ] {
            assert!(tokenize(lone).is_err(), "{lone}");
        }
    }

    #[test]
    fn a_doubled_backtick_is_one_backtick_in_a_quoted_identifier() {
        let toks = tokenize("`a``b` `` ```x`").unwrap();
        let names: Vec<_> = toks
            .iter()
            .filter_map(|t| match &t.tok {
                Tok::QuotedIdent(s) => Some(s.as_str()),
                Tok::Eof => None,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(names, ["a`b", "", "`x"]);
        assert!(tokenize("`a``").is_err());
    }

    #[test]
    fn permits_negative_minimum_magnitude_for_parser_to_resolve() {
        for source in ["-9223372036854775808", "- 0009223372036854775808"] {
            let tokens = tokenize(source).unwrap();
            assert_eq!(tokens[0].tok, Tok::Minus);
            assert_eq!(tokens.len(), 3);
        }
        assert!(tokenize("9223372036854775809").is_err());
    }
}
