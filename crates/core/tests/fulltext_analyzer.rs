use brainwire_core::fulltext::{
    count_phrase, parse_query, tokens, Analyzer, Edits, Occur, QueryError, Term,
};
use Analyzer::{StandardEmoji as E, StandardFolding as F, StandardNoStopWords as N};

fn toks(a: Analyzer, t: &str) -> Vec<String> {
    tokens(a, t).collect()
}

#[test]
fn nfc_and_nfd_fold_to_the_same_terms() {
    assert_eq!(toks(F, "S\u{e3}o Paulo"), ["sao", "paulo"]);
    assert_eq!(toks(F, "Sa\u{303}o Paulo"), ["sao", "paulo"]);
    assert_eq!(toks(F, "AÇÃO ação acao"), ["acao"; 3]);
    assert_eq!(toks(N, "ação"), ["ação"]);
}

#[test]
fn folding_table_pins_latin_letters() {
    let got = toks(F, "ç ã õ é ñ ß æ ø œ ł đ þ ŧ Ŧ");
    assert_eq!(
        got,
        "c a o e n ss ae o oe l d th t t"
            .split(' ')
            .collect::<Vec<_>>()
    );
}

#[test]
fn segmentation_cases() {
    assert_eq!(toks(F, "e-mail"), ["e", "mail"]);
    assert_eq!(toks(F, "3.14"), ["3.14"]);
    assert_eq!(toks(F, "don't"), ["don't"]);
    assert_eq!(toks(F, "🚀 deploy"), ["deploy"]);
    assert!(toks(F, &"a".repeat(129)).is_empty());
    assert_eq!(toks(F, &"a".repeat(128)).len(), 1);
    assert_eq!(toks(F, "de o the não"), ["de", "o", "the", "nao"]);
}

#[test]
fn emoji_are_terms_of_their_analyzer() {
    assert_eq!(toks(E, "🚀 Ação, já!"), ["🚀", "acao", "ja"]);
    assert_eq!(toks(E, "ok🎉🎉"), ["ok", "🎉", "🎉"]);
    // Neither the skin tone nor the presentation selector makes another term.
    assert_eq!(toks(E, "👍🏽 👍"), ["👍"; 2]);
    assert_eq!(toks(E, "\u{2764}\u{FE0F} \u{2764}"), ["\u{2764}"; 2]);
    // A flag and a joined family stay whole.
    assert_eq!(toks(E, "🇧🇷"), ["🇧🇷"]);
    assert_eq!(toks(E, "👨‍👩‍👧").len(), 1);
    assert!(toks(E, "... - / \u{1F3FD}").is_empty());
    let text = "Relatório de São João 3.14 e-mail don't Straße 42";
    assert_eq!(toks(E, text), toks(F, text));
    let query = parse_query(E, "deploy -🚀").unwrap().terms;
    assert_eq!(query[1], ("🚀".into(), Occur::MustNot));
    assert_eq!(parse_query(F, "🚀"), Err(QueryError::NoPositiveTerm));
}

#[test]
fn golden_terms() {
    let raw = include_str!("fixtures/fulltext_terms.json");
    let cases: Vec<(String, String, Vec<String>)> = serde_json::from_str(raw).unwrap();
    assert!(cases.len() >= 10);
    for (an, text, want) in cases {
        let a = Analyzer::from_name(&an).unwrap();
        assert_eq!(toks(a, &text), want, "{an}: {text}");
    }
}

fn q(text: &str) -> Vec<(Term, Occur)> {
    parse_query(F, text).unwrap().terms
}

#[test]
fn query_terms_and_operators() {
    use Occur::*;
    assert_eq!(
        q("falha deploy"),
        [("deploy".into(), Should), ("falha".into(), Should)]
    );
    assert_eq!(
        q("+deploy -rollback falha"),
        [
            ("deploy".into(), Must),
            ("falha".into(), Should),
            ("rollback".into(), MustNot)
        ]
    );
    assert_eq!(
        q("\\+a \\\"b\\\\"),
        [("a".into(), Should), ("b".into(), Should)]
    );
    assert_eq!(q("+e-mail"), [("e".into(), Must), ("mail".into(), Must)]);
    assert_eq!(q("a A á").len(), 1);
    assert_eq!(q("+a -a b"), [("a".into(), MustNot), ("b".into(), Should)]);
}

#[test]
fn query_refusals_name_the_construct_and_offset() {
    let syn = |t: &str| match parse_query(F, t) {
        Err(QueryError::Syntax { construct, offset }) => (construct, offset),
        other => panic!("{t}: {other:?}"),
    };
    assert_eq!(syn("a \"b c"), ("phrase without its closing quote", 2));
    assert_eq!(syn("ab\"c\""), ("phrase inside a word", 2));
    assert_eq!(syn("\"a b\"~2"), ("text right after a phrase", 5));
    assert_eq!(syn("a*b"), ("wildcard", 1));
    assert_eq!(syn("*ab"), ("wildcard", 0));
    assert_eq!(syn("*"), ("wildcard", 0));
    assert_eq!(syn("e-*"), ("wildcard", 2));
    assert_eq!(syn("a?"), ("wildcard", 1));
    assert_eq!(syn("a ~1"), ("fuzzy without a word", 2));
    for t in ["a~3", "a~12", "a~0.5", "a~b", "a~1*"] {
        assert_eq!(syn(t), ("fuzzy other than ~0, ~1 or ~2", 1), "{t}");
    }
    assert_eq!(syn("a^2"), ("boost", 1));
    assert_eq!(syn("title:a"), ("field", 5));
    assert_eq!(syn("(a)"), ("group", 0));
    assert_eq!(syn("[a TO b]"), ("range", 0));
    assert_eq!(syn("{a"), ("range", 0));
    assert_eq!(syn("a AND b"), ("boolean keyword", 2));
    assert_eq!(syn("!a"), ("boolean keyword", 0));
    assert_eq!(syn("a && b"), ("boolean keyword", 2));
    assert_eq!(syn("a || b"), ("boolean keyword", 2));
    assert_eq!(syn("a OR b").0, "boolean keyword");
    assert_eq!(syn("NOT a").0, "boolean keyword");
    assert_eq!(q("a and b").len(), 3);

    assert_eq!(parse_query(F, "-a"), Err(QueryError::NoPositiveTerm));
    assert_eq!(parse_query(F, &"a".repeat(4097)), Err(QueryError::TooLong));
    let many = (0..33)
        .map(|i| format!("w{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(parse_query(F, &many), Err(QueryError::TooManyTerms));

    assert_eq!(
        parse_query(F, "ab?").unwrap_err().to_string(),
        "fulltext query syntax not supported: wildcard at offset 2; supported: words, \"a phrase\", prefix*, fuzzy~, +required, -excluded"
    );
    assert_eq!(
        QueryError::NoPositiveTerm.to_string(),
        "fulltext query has no positive term"
    );
    assert_eq!(
        QueryError::TooLong.to_string(),
        "fulltext query exceeds 4096 bytes"
    );
    assert_eq!(
        QueryError::TooManyTerms.to_string(),
        "fulltext query has more than 32 distinct terms"
    );
}

#[test]
fn nfc_and_nfd_agree_outside_the_latin_table() {
    for (nfc, nfd, want) in [
        ("й", "и\u{306}", "и"),
        ("ế", "e\u{302}\u{301}", "e"),
        ("ǎ", "a\u{30c}", "a"),
        ("São", "Sa\u{303}o", "sao"),
        ("ação", "ac\u{327}a\u{303}o", "acao"),
    ] {
        assert_eq!(toks(F, nfc), [want], "{nfc}");
        assert_eq!(toks(F, nfd), [want], "{nfd}");
    }
    assert_eq!(toks(F, "한국어"), ["한국어"]);
    assert_eq!(toks(F, "İstanbul ẞ"), ["istanbul", "ss"]);
    assert_eq!(toks(N, "e\u{301}"), ["e\u{301}"]);
}

#[test]
fn query_edge_cases() {
    use Occur::*;
    assert_eq!(q("+-x"), [("x".into(), Must)]);
    for t in ["+", "", "  "] {
        assert_eq!(parse_query(F, t), Err(QueryError::NoPositiveTerm), "{t:?}");
    }
    assert_eq!(q("a\\"), [("a".into(), Should)]);
    assert_eq!(q("Sa\u{303}o"), [("sao".into(), Should)]);
    for (t, off) in [("+!a", 1), ("-!a", 1), ("!a", 0)] {
        assert_eq!(
            parse_query(F, t),
            Err(QueryError::Syntax {
                construct: "boolean keyword",
                offset: off
            })
        );
    }
    assert_eq!(
        parse_query(F, "é?"),
        Err(QueryError::Syntax {
            construct: "wildcard",
            offset: 2
        })
    );
}

#[test]
fn phrases_and_prefixes() {
    use Occur::*;
    let phrase = |words: &str| Term::Phrase(words.split(' ').map(String::from).collect());
    let prefix = |start: &str| Term::Prefix(start.into());
    assert_eq!(
        q("\"Falha no  Deploy\""),
        [(phrase("falha no deploy"), Should)]
    );
    assert_eq!(
        q("+\"São Paulo\" -\"e-mail\" api"),
        [
            ("api".into(), Should),
            (phrase("e mail"), MustNot),
            (phrase("sao paulo"), Must)
        ]
    );
    // One word in quotes is a word, and operators inside are text.
    assert_eq!(q("\"deploy\""), [("deploy".into(), Should)]);
    assert_eq!(q("\"a* (b) c/d\""), [(phrase("a b c d"), Should)]);
    assert_eq!(q("\"a \\\" b\""), [(phrase("a b"), Should)]);
    assert_eq!(parse_query(F, "\"\""), Err(QueryError::NoPositiveTerm));
    assert_eq!(
        q("DEPL* deploy"),
        [("deploy".into(), Should), (prefix("depl"), Should)]
    );
    assert_eq!(q("Sa\u{303}*"), [(prefix("sa"), Should)]);
    assert_eq!(q("+e-ma*"), [("e".into(), Must), (prefix("ma"), Must)]);
    let long = format!("\"{}\"", "a ".repeat(33));
    assert_eq!(parse_query(F, &long), Err(QueryError::TooManyTerms));

    let count = |text: &str, words: &str| {
        let words: Vec<String> = words.split(' ').map(String::from).collect();
        count_phrase(F, text, &words)
    };
    assert_eq!(count("a a a b", "a a"), (2, 4));
    assert_eq!(
        count("Falha, no deploy. falha no Deploy", "falha no deploy"),
        (2, 6)
    );
    assert_eq!(count("falha deploy no", "falha no"), (0, 3));
    assert_eq!(count("a", "a b"), (0, 1));
}

#[test]
fn fuzzy_words() {
    use Occur::*;
    let fuzzy = |word: &str, edits| Term::Fuzzy(word.into(), edits);
    assert_eq!(q("Deplyo~"), [(fuzzy("deplyo", 2), Should)]);
    assert_eq!(
        q("+São~1 a~0"),
        [("a".into(), Should), (fuzzy("sao", 1), Must)]
    );
    assert_eq!(
        q("-e-mial~2 x"),
        [
            ("e".into(), MustNot),
            ("x".into(), Should),
            (fuzzy("mial", 2), MustNot)
        ]
    );

    // Every pair of short words over three letters, against the textbook recursion; and what
    // a word is refused at begins no close word.
    fn edits(a: &[u8], b: &[u8]) -> usize {
        let (Some((x, more_a)), Some((y, more_b))) = (a.split_last(), b.split_last()) else {
            return a.len() + b.len();
        };
        let mut least = (edits(more_a, more_b) + usize::from(x != y))
            .min(edits(more_a, b) + 1)
            .min(edits(a, more_b) + 1);
        if a.len() > 1 && b.len() > 1 && a[a.len() - 2] == *y && b[b.len() - 2] == *x {
            least = least.min(edits(&a[..a.len() - 2], &b[..b.len() - 2]) + 1);
        }
        least
    }
    let mut words = vec![String::new()];
    for from in 0.. {
        if words[from].len() == 5 {
            break;
        }
        for c in ["a", "b", "c"] {
            words.push(words[from].clone() + c);
        }
    }
    for word in ["abca", "b", "ccabb"] {
        for most in [1, 2] {
            let close = Edits::new(word, most);
            let near = |w: &String| edits(word.as_bytes(), w.as_bytes()) <= usize::from(most);
            for other in &words {
                let got = close.compare(other);
                assert_eq!(got.is_ok(), near(other), "{word}~{most} {other}");
                if let Err(start) = got {
                    let shares =
                        |w: &&String| start < other.len() && w.starts_with(&other[..start]);
                    let missed = words.iter().filter(shares).find(|w| near(w));
                    assert_eq!(missed, None, "{word}~{most} skipped at {other}");
                }
            }
        }
    }
}
