//! Full-text analyzer and query parser for the native BM25 index.
//! See docs/design/2026-12-04-fulltext-bm25-design.md (sections 3 and 5).

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use unicode_normalization::{char::is_combining_mark, UnicodeNormalization};
use unicode_segmentation::UnicodeSegmentation;

pub const K1: f64 = 1.2;
pub const B: f64 = 0.75;
pub const MAX_TOKEN_BYTES: usize = 128;
pub const MAX_FIELD_TOKENS: usize = 32_768;
pub const MAX_DOC_TERMS: usize = 4_096;
pub const MAX_FIELDS: usize = 16;
pub const MAX_INDEXES: usize = 32;
pub const MAX_QUERY_BYTES: usize = 4_096;
pub const MAX_QUERY_TERMS: usize = 32;
pub const DEFAULT_LIMIT: usize = 1_000;
pub const MAX_WINDOW: usize = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Analyzer {
    #[serde(rename = "standard-folding")]
    StandardFolding,
    #[serde(rename = "standard-no-stop-words")]
    StandardNoStopWords,
    /// Not the default: a store with such an index cannot go back to a build before 0.46.
    #[serde(rename = "standard-emoji")]
    StandardEmoji,
}

impl Analyzer {
    pub const ALL: [Analyzer; 3] = [
        Analyzer::StandardFolding,
        Analyzer::StandardNoStopWords,
        Analyzer::StandardEmoji,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Analyzer::StandardFolding => "standard-folding",
            Analyzer::StandardNoStopWords => "standard-no-stop-words",
            Analyzer::StandardEmoji => "standard-emoji",
        }
    }

    pub fn from_name(name: &str) -> Option<Analyzer> {
        Self::ALL.into_iter().find(|a| a.name() == name)
    }

    pub fn description(self) -> &'static str {
        match self {
            Analyzer::StandardFolding => {
                "Unicode word segmentation, lowercase, Latin accent folding, no stop words"
            }
            Analyzer::StandardNoStopWords => {
                "Unicode word segmentation, lowercase, no folding, no stop words"
            }
            Analyzer::StandardEmoji => "standard-folding that also keeps emoji, without skin tone",
        }
    }
}

/// Letters that do not decompose canonically, mapped to their ASCII spelling.
fn fold_char(c: char, out: &mut String) {
    out.push_str(match c {
        'æ' => "ae",
        'œ' => "oe",
        'ø' => "o",
        'ð' | 'đ' => "d",
        'ħ' => "h",
        'ŧ' => "t",
        'ł' | 'ŀ' => "l",
        'ŋ' | 'ŉ' => "n",
        'ı' => "i",
        'ĳ' => "ij",
        'ĸ' => "k",
        'ſ' => "s",
        'þ' => "th",
        'ß' => "ss",
        _ => {
            out.push(c);
            return;
        }
    });
}

/// Lowercase, decompose (NFD), drop every combining mark, recompose (NFC so
/// Hangul stays whole), then map the non-decomposable Latin letters.
fn fold(word: &str) -> String {
    // ASCII has no marks to strip and nothing for `fold_char` to map.
    if word.is_ascii() {
        return word.to_ascii_lowercase();
    }
    fold_unicode(word)
}

fn fold_unicode(word: &str) -> String {
    let lower: String = word.chars().flat_map(char::to_lowercase).collect();
    let stripped: String = lower
        .nfd()
        .filter(|c| !is_combining_mark(*c))
        .collect::<String>()
        .nfc()
        .collect();
    let mut out = String::with_capacity(stripped.len());
    for c in stripped.chars() {
        fold_char(c, &mut out);
    }
    out
}

/// The blocks that hold the emoji, without the skin tones. They also hold a few other
/// pictographs, which are as searchable as an emoji is.
fn is_emoji(c: char) -> bool {
    matches!(c, '\u{2300}'..='\u{23FF}' | '\u{2600}'..='\u{27BF}' | '\u{2B00}'..='\u{2BFF}'
        | '\u{1F000}'..='\u{1FAFF}')
        && !is_skin_tone(c)
}

fn is_skin_tone(c: char) -> bool {
    matches!(c, '\u{1F3FB}'..='\u{1F3FF}')
}

/// Lazy token stream; callers stop at `MAX_FIELD_TOKENS`.
/// `StandardNoStopWords` does no normalization: NFC and NFD spellings differ.
/// The 128-byte token limit applies after lowercasing and folding.
pub fn tokens(analyzer: Analyzer, text: &str) -> impl Iterator<Item = String> + '_ {
    let emoji = analyzer == Analyzer::StandardEmoji;
    let words = (!emoji).then(|| text.unicode_words());
    let or_emoji = emoji.then(|| {
        text.split_word_bounds()
            .filter(|w| w.chars().any(|c| c.is_alphanumeric() || is_emoji(c)))
    });
    let words = words.into_iter().flatten();
    words
        .chain(or_emoji.into_iter().flatten())
        .filter_map(move |w| {
            let out = match analyzer {
                Analyzer::StandardFolding => fold(w),
                Analyzer::StandardNoStopWords => w.chars().flat_map(char::to_lowercase).collect(),
                Analyzer::StandardEmoji => {
                    fold(&w.chars().filter(|c| !is_skin_tone(*c)).collect::<String>())
                }
            };
            (!out.is_empty() && out.len() <= MAX_TOKEN_BYTES).then_some(out)
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Occur {
    Should,
    Must,
    MustNot,
}

/// What one clause of a query looks for, already analyzed.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Term {
    Word(String),
    /// `depl*`: every word that starts with it.
    Prefix(String),
    /// `deplyo~`: every word at most this many edits (1 or 2) away from it.
    Fuzzy(String, u8),
    /// `"falha no deploy"`: two words or more, side by side in one field.
    Phrase(Vec<String>),
}

impl From<&str> for Term {
    fn from(word: &str) -> Self {
        Term::Word(word.into())
    }
}

/// The edits that turn `a` into the words it is compared with, one after the other: a letter
/// added, removed or changed, or two neighbours swapped. In a sorted dictionary most words
/// need no comparison: see [`Edits::compare`].
pub struct Edits {
    word: Vec<char>,
    most: usize,
}

impl Edits {
    pub fn new(word: &str, most: u8) -> Self {
        let word = word.chars().collect();
        Edits {
            word,
            most: usize::from(most),
        }
    }

    /// `Ok` when `other` is close enough; else the bytes of its start no close word begins
    /// with, or all of them when only the whole word is too far.
    pub fn compare(&self, other: &str) -> Result<(), usize> {
        let mut before: Vec<usize> = Vec::new();
        let mut row: Vec<usize> = (0..=self.word.len()).collect();
        let mut last = None;
        for (i, (at, c)) in other.char_indices().enumerate() {
            let mut next = vec![i + 1];
            for (j, &w) in self.word.iter().enumerate() {
                let mut edits = (row[j] + usize::from(w != c)).min(row[j + 1] + 1);
                edits = edits.min(next[j] + 1);
                if j > 0 && last == Some(w) && self.word[j - 1] == c {
                    edits = edits.min(before[j - 1] + 1);
                }
                next.push(edits);
            }
            last = Some(c);
            before = std::mem::replace(&mut row, next);
            let least = |row: &[usize]| row.iter().copied().min().unwrap_or(0);
            // A swap reaches over one row, so the one before must be spent too.
            if least(&row) > self.most && least(&before) >= self.most {
                return Err(at + c.len_utf8());
            }
        }
        if row[self.word.len()] <= self.most {
            Ok(())
        } else {
            Err(other.len())
        }
    }
}

/// How often `words` stand side by side in `text`, and the field length [`tokens`] gives it.
pub fn count_phrase(analyzer: Analyzer, text: &str, words: &[String]) -> (u32, u32) {
    let mut last = std::collections::VecDeque::with_capacity(words.len() + 1);
    let (mut found, mut length) = (0, 0);
    for token in tokens(analyzer, text).take(MAX_FIELD_TOKENS) {
        length += 1;
        last.push_back(token);
        if last.len() > words.len() {
            last.pop_front();
        }
        found += u32::from(last.iter().eq(words));
    }
    (found, length)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FulltextQuery {
    /// Distinct and sorted; a repeat keeps its strongest occur.
    pub terms: Vec<(Term, Occur)>,
}

#[derive(Debug, PartialEq, thiserror::Error)]
pub enum QueryError {
    #[error(
        "fulltext query syntax not supported: {construct} at offset {offset}; supported: words, \"a phrase\", prefix*, fuzzy~, +required, -excluded"
    )]
    Syntax {
        construct: &'static str,
        offset: usize,
    },
    #[error("fulltext query exceeds 4096 bytes")]
    TooLong,
    #[error("fulltext query has more than 32 distinct terms")]
    TooManyTerms,
    #[error("fulltext query has no positive term")]
    NoPositiveTerm,
}

/// Whether a `*` after this character continues a word.
fn ends_a_word(c: char) -> bool {
    c.is_alphanumeric() || is_combining_mark(c) || is_emoji(c)
}

fn syntax(construct: &'static str, offset: usize) -> QueryError {
    QueryError::Syntax { construct, offset }
}

pub fn parse_query(analyzer: Analyzer, text: &str) -> Result<FulltextQuery, QueryError> {
    if text.len() > MAX_QUERY_BYTES {
        return Err(QueryError::TooLong);
    }
    let mut terms: BTreeMap<Term, Occur> = BTreeMap::new();
    let mut chars = text.char_indices().peekable();
    while let Some(&(start, c)) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
            continue;
        }
        // One whitespace-separated clause, unescaped into `buf`.
        let mut occur = Occur::Should;
        let mut buf = String::new();
        let mut first = true;
        let mut escaped = false;
        let mut end = start;
        // Where an open quote started; the clause is a phrase once it closed.
        let mut quote = None;
        let mut phrase = false;
        let mut prefix = false;
        let mut fuzzy = None;
        while let Some(&(i, c)) = chars.peek() {
            if !escaped && quote.is_none() && c.is_whitespace() {
                break;
            }
            chars.next();
            end = i + c.len_utf8();
            if escaped {
                escaped = false;
                buf.push(c);
            } else if c == '\\' {
                escaped = true;
                // A trailing lone backslash is plain text.
                if chars.peek().is_none() {
                    buf.push(c);
                }
            } else if c == '"' {
                if quote.take().is_some() {
                    phrase = true;
                    if chars.peek().is_some_and(|(_, c)| !c.is_whitespace()) {
                        return Err(syntax("text right after a phrase", i + 1));
                    }
                } else if buf.is_empty() {
                    quote = Some(i);
                } else {
                    return Err(syntax("phrase inside a word", i));
                }
            } else if quote.is_some() {
                buf.push(c);
            } else if first && (c == '+' || c == '-') {
                occur = if c == '+' {
                    Occur::Must
                } else {
                    Occur::MustNot
                };
            } else {
                let rest = &text[i..];
                match c {
                    '*' if rest[1..].chars().next().is_none_or(char::is_whitespace)
                        && buf.ends_with(ends_a_word) =>
                    {
                        prefix = true;
                    }
                    '*' | '?' => return Err(syntax("wildcard", i)),
                    '~' if buf.ends_with(ends_a_word) => {
                        let edits = rest[1..].split(char::is_whitespace).next();
                        fuzzy = Some(match edits.unwrap_or_default() {
                            "" | "2" => 2,
                            "1" => 1,
                            "0" => 0,
                            _ => return Err(syntax("fuzzy other than ~0, ~1 or ~2", i)),
                        });
                        chars.next_if(|(_, c)| c.is_ascii_digit());
                    }
                    '~' => return Err(syntax("fuzzy without a word", i)),
                    '^' => return Err(syntax("boost", i)),
                    ':' => return Err(syntax("field", i)),
                    '(' | ')' => return Err(syntax("group", i)),
                    '[' | ']' | '{' | '}' => return Err(syntax("range", i)),
                    '!' if buf.is_empty() => return Err(syntax("boolean keyword", i)),
                    '&' | '|' if rest.starts_with("&&") || rest.starts_with("||") => {
                        return Err(syntax("boolean keyword", i));
                    }
                    _ => buf.push(c),
                }
            }
            first = false;
        }
        if let Some(start) = quote {
            return Err(syntax("phrase without its closing quote", start));
        }
        if matches!(&text[start..end], "AND" | "OR" | "NOT") {
            return Err(syntax("boolean keyword", start));
        }
        let mut words: Vec<String> = tokens(analyzer, &buf).collect();
        let clause = if phrase && words.len() > 1 {
            vec![Term::Phrase(words)]
        } else {
            let last = match fuzzy {
                _ if prefix => words.pop().map(Term::Prefix),
                Some(edits @ 1..) => words.pop().map(|word| Term::Fuzzy(word, edits)),
                _ => None,
            };
            words.into_iter().map(Term::Word).chain(last).collect()
        };
        for term in clause {
            let e = terms.entry(term).or_insert(occur);
            *e = (*e).max(occur);
        }
    }
    let words = |term: &Term| match term {
        Term::Phrase(words) => words.len(),
        _ => 1,
    };
    if terms.keys().map(words).sum::<usize>() > MAX_QUERY_TERMS {
        return Err(QueryError::TooManyTerms);
    }
    if !terms.values().any(|o| *o != Occur::MustNot) {
        return Err(QueryError::NoPositiveTerm);
    }
    Ok(FulltextQuery {
        terms: terms.into_iter().collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ascii_fast_path_folds_like_the_unicode_path() {
        let all: String = (0u8..128).map(char::from).collect();
        assert_eq!(fold(&all), fold_unicode(&all));
        assert_eq!(fold("DeployRollBack42"), fold_unicode("DeployRollBack42"));
    }
}
