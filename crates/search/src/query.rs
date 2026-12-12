//! Lucene's classic query syntax (`QueryParser`, which Clouseau and Nouveau both extend):
//! terms, `field:term`, `"phrases"~slop`, `prefix*`, `wild?ca*rd`, `fuzzy~1`, `/regex/`,
//! `[a TO b]`, `{a TO b}` (and mixed, `*` open), `(groups)`, `^boosts`, `AND`/`&&`, `OR`/`||`,
//! `NOT`/`!`, `+required`, `-prohibited`, `\` escapes, `*:*`.
//!
//! Clauses combine as `QueryParserBase.addClause` does with the default operator OR: a clause
//! is optional unless `+`, `AND` (which also makes the clause before it required) or `-`/`NOT`
//! (prohibited) say otherwise.

use crate::Error;

/// How a clause takes part in a boolean query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occur {
    Must,
    Should,
    MustNot,
}

/// A parsed query; fields still names (`None`: the default field).
#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    /// `*:*`.
    All,
    Bool(Vec<(Occur, Node)>),
    Term {
        field: Option<String>,
        text: String,
    },
    Phrase {
        field: Option<String>,
        text: String,
        slop: u32,
    },
    /// `text*` (text without the star).
    Prefix {
        field: Option<String>,
        text: String,
    },
    Wildcard {
        field: Option<String>,
        pattern: String,
    },
    Regex {
        field: Option<String>,
        pattern: String,
    },
    Fuzzy {
        field: Option<String>,
        text: String,
        edits: u8,
    },
    Range {
        field: Option<String>,
        lo: Option<String>,
        hi: Option<String>,
        lo_inc: bool,
        hi_inc: bool,
    },
    Boost(Box<Node>, f32),
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    /// A word, its escapes resolved; `wild` when it holds an unescaped `*` or `?`.
    Word {
        text: String,
        wild: bool,
        /// The raw text, escapes kept (wildcards need to tell `\*` from `*`).
        raw: String,
    },
    Quoted(String),
    Regex(String),
    Colon,
    Caret,
    Tilde,
    Plus,
    Minus,
    Not,
    And,
    Or,
    LParen,
    RParen,
    /// `[` or `{`.
    RangeStart(bool),
    /// `]` or `}`.
    RangeEnd(bool),
    To,
}

fn is_term_start(c: char) -> bool {
    !matches!(
        c,
        ' ' | '\t'
            | '\n'
            | '\r'
            | '\u{3000}'
            | '+'
            | '-'
            | '!'
            | '('
            | ')'
            | ':'
            | '^'
            | '['
            | ']'
            | '"'
            | '{'
            | '}'
            | '~'
            | '\\'
            | '/'
    )
}

fn is_term_char(c: char) -> bool {
    is_term_start(c) || c == '-' || c == '+'
}

fn lex(q: &str) -> Result<Vec<Tok>, Error> {
    let cs: Vec<char> = q.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    let mut in_range = false;
    let bad = |m: &str| Error::BadRequest(format!("Cannot parse '{q}': {m}"));
    while i < cs.len() {
        let c = cs[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if in_range {
            match c {
                ']' | '}' => {
                    out.push(Tok::RangeEnd(c == ']'));
                    in_range = false;
                    i += 1;
                }
                '"' => {
                    let (s, n) = quoted(&cs, i).ok_or_else(|| bad("unterminated quote"))?;
                    out.push(Tok::Quoted(s));
                    i = n;
                }
                _ => {
                    let start = i;
                    let mut s = String::new();
                    while i < cs.len() && !cs[i].is_whitespace() && cs[i] != ']' && cs[i] != '}' {
                        if cs[i] == '\\' && i + 1 < cs.len() {
                            i += 1;
                        }
                        s.push(cs[i]);
                        i += 1;
                    }
                    let raw: String = cs[start..i].iter().collect();
                    if raw == "TO" {
                        out.push(Tok::To);
                    } else {
                        out.push(Tok::Word {
                            wild: raw == "*",
                            text: s,
                            raw,
                        });
                    }
                }
            }
            continue;
        }
        match c {
            '(' => out.push(Tok::LParen),
            ')' => out.push(Tok::RParen),
            ':' => out.push(Tok::Colon),
            '^' => out.push(Tok::Caret),
            '~' => out.push(Tok::Tilde),
            '+' => out.push(Tok::Plus),
            '-' => out.push(Tok::Minus),
            '!' => out.push(Tok::Not),
            '[' | '{' => {
                out.push(Tok::RangeStart(c == '['));
                in_range = true;
            }
            '&' if cs.get(i + 1) == Some(&'&') => {
                out.push(Tok::And);
                i += 1;
            }
            '|' if cs.get(i + 1) == Some(&'|') => {
                out.push(Tok::Or);
                i += 1;
            }
            '"' => {
                let (s, n) = quoted(&cs, i).ok_or_else(|| bad("unterminated quote"))?;
                out.push(Tok::Quoted(s));
                i = n;
                continue;
            }
            '/' => {
                let mut j = i + 1;
                let mut s = String::new();
                while j < cs.len() && cs[j] != '/' {
                    if cs[j] == '\\' && j + 1 < cs.len() {
                        // `\/` is a slash; other escapes stay for the regex
                        if cs[j + 1] != '/' {
                            s.push('\\');
                        }
                        j += 1;
                    }
                    s.push(cs[j]);
                    j += 1;
                }
                if j >= cs.len() {
                    return Err(bad("unterminated regular expression"));
                }
                out.push(Tok::Regex(s));
                i = j + 1;
                continue;
            }
            _ if is_term_start(c) || c == '\\' => {
                let start = i;
                let mut s = String::new();
                let mut wild = false;
                while i < cs.len() && (is_term_char(cs[i]) || cs[i] == '\\') {
                    if cs[i] == '\\' {
                        if i + 1 >= cs.len() {
                            return Err(bad("a term cannot end with an escape"));
                        }
                        i += 1;
                        s.push(cs[i]);
                    } else {
                        if cs[i] == '*' || cs[i] == '?' {
                            wild = true;
                        }
                        s.push(cs[i]);
                    }
                    i += 1;
                }
                let raw: String = cs[start..i].iter().collect();
                out.push(match raw.as_str() {
                    "AND" => Tok::And,
                    "OR" => Tok::Or,
                    "NOT" => Tok::Not,
                    _ => Tok::Word { text: s, wild, raw },
                });
                continue;
            }
            _ => return Err(bad(&format!("unexpected '{c}'"))),
        }
        i += 1;
    }
    if in_range {
        return Err(bad("unterminated range"));
    }
    Ok(out)
}

/// A quoted string from `cs[at]` (`"`): its text (escapes resolved) and where it ends.
fn quoted(cs: &[char], at: usize) -> Option<(String, usize)> {
    let mut j = at + 1;
    let mut s = String::new();
    while j < cs.len() && cs[j] != '"' {
        if cs[j] == '\\' && j + 1 < cs.len() {
            j += 1;
        }
        s.push(cs[j]);
        j += 1;
    }
    (j < cs.len()).then_some((s, j + 1))
}

struct Parser<'a> {
    toks: Vec<Tok>,
    at: usize,
    q: &'a str,
}

/// A clause's modifier.
#[derive(Clone, Copy, PartialEq)]
enum Mod {
    None,
    Req,
    Not,
}

/// The conjunction before a clause.
#[derive(Clone, Copy, PartialEq)]
enum Conj {
    None,
    And,
    Or,
}

/// Parses a query.
pub fn parse(q: &str) -> Result<Node, Error> {
    let mut p = Parser {
        toks: lex(q)?,
        at: 0,
        q,
    };
    if p.toks.is_empty() {
        // Lucene: an empty query is a parse error
        return Err(p.err("empty query"));
    }
    let n = p.query(None)?;
    if p.at < p.toks.len() {
        return Err(p.err(&format!("unexpected {:?}", p.toks[p.at])));
    }
    Ok(n)
}

impl Parser<'_> {
    fn err(&self, m: &str) -> Error {
        Error::BadRequest(format!("Cannot parse '{}': {m}", self.q))
    }

    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.at).cloned();
        self.at += 1;
        t
    }

    fn eat(&mut self, t: &Tok) -> bool {
        if self.peek() == Some(t) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn modifier(&mut self) -> Mod {
        match self.peek() {
            Some(Tok::Plus) => {
                self.at += 1;
                Mod::Req
            }
            Some(Tok::Minus) | Some(Tok::Not) => {
                self.at += 1;
                Mod::Not
            }
            _ => Mod::None,
        }
    }

    fn conjunction(&mut self) -> Conj {
        match self.peek() {
            Some(Tok::And) => {
                self.at += 1;
                Conj::And
            }
            Some(Tok::Or) => {
                self.at += 1;
                Conj::Or
            }
            _ => Conj::None,
        }
    }

    fn at_clause_end(&self) -> bool {
        matches!(self.peek(), None | Some(Tok::RParen))
    }

    fn query(&mut self, field: Option<&str>) -> Result<Node, Error> {
        let mut clauses: Vec<(Occur, Node)> = Vec::new();
        let m = self.modifier();
        let first = self.clause(field)?;
        let single = (m == Mod::None).then(|| first.clone());
        add_clause(&mut clauses, Conj::None, m, first);
        while !self.at_clause_end() {
            let c = self.conjunction();
            let m = self.modifier();
            if self.at_clause_end() {
                return Err(self.err("missing a clause"));
            }
            let q = self.clause(field)?;
            add_clause(&mut clauses, c, m, q);
        }
        if clauses.len() == 1 {
            if let Some(s) = single {
                return Ok(s);
            }
        }
        Ok(Node::Bool(clauses))
    }

    fn clause(&mut self, field: Option<&str>) -> Result<Node, Error> {
        // `field:` before the clause
        let mut field = field.map(str::to_string);
        if let (Some(Tok::Word { text, .. }), Some(Tok::Colon)) = (self.toks.get(self.at), self.toks.get(self.at + 1)) {
            let name = text.clone();
            self.at += 2;
            // `*:*`
            if name == "*" {
                if let Some(Tok::Word { raw, .. }) = self.peek() {
                    if raw == "*" {
                        self.at += 1;
                        return self.boost(Node::All);
                    }
                }
            }
            field = Some(name);
        }
        if self.eat(&Tok::LParen) {
            let q = self.query(field.as_deref())?;
            if !self.eat(&Tok::RParen) {
                return Err(self.err("missing ')'"));
            }
            return self.boost(q);
        }
        self.term(field)
    }

    fn boost(&mut self, n: Node) -> Result<Node, Error> {
        if self.eat(&Tok::Caret) {
            let b = match self.next() {
                Some(Tok::Word { text, .. }) => text.parse::<f32>().map_err(|_| self.err("bad boost"))?,
                _ => return Err(self.err("missing boost")),
            };
            return Ok(Node::Boost(Box::new(n), b));
        }
        Ok(n)
    }

    /// A number after `~` (fuzziness or slop), if any.
    fn tilde_number(&mut self) -> Option<f32> {
        if let Some(Tok::Word { text, .. }) = self.peek() {
            if let Ok(v) = text.parse::<f32>() {
                self.at += 1;
                return Some(v);
            }
        }
        None
    }

    fn term(&mut self, field: Option<String>) -> Result<Node, Error> {
        match self.next() {
            Some(Tok::Word { text, wild, raw }) => {
                if self.eat(&Tok::Tilde) {
                    // Lucene: `~` alone is 2 edits, `~0.5` the old similarity (0.5 -> 2... as
                    // floor((1 - s) * len) clamped to 2), `~1` one edit
                    let n = self.tilde_number();
                    let edits = match n {
                        None => 2,
                        Some(v) if v >= 1.0 => v.min(2.0) as u8,
                        Some(v) => (((1.0 - v) * text.chars().count() as f32) as u8).min(2),
                    };
                    let node = Node::Fuzzy { field, text, edits };
                    return self.boost(node);
                }
                let node = if wild {
                    // `abc*` (one star, at the end) is a prefix query
                    let stars = raw.matches('*').count();
                    if raw.ends_with('*') && !raw.ends_with("\\*") && stars == 1 && !raw.contains('?') {
                        Node::Prefix {
                            field,
                            text: text[..text.len() - 1].to_string(),
                        }
                    } else {
                        Node::Wildcard {
                            field,
                            pattern: wildcard_pattern(&raw),
                        }
                    }
                } else {
                    Node::Term { field, text }
                };
                self.boost(node)
            }
            Some(Tok::Quoted(text)) => {
                let slop = if self.eat(&Tok::Tilde) {
                    self.tilde_number().unwrap_or(0.0) as u32
                } else {
                    0
                };
                self.boost(Node::Phrase { field, text, slop })
            }
            Some(Tok::Regex(pattern)) => self.boost(Node::Regex { field, pattern }),
            Some(Tok::RangeStart(lo_inc)) => {
                let lo = self.range_end()?;
                if !self.eat(&Tok::To) {
                    return Err(self.err("missing TO in a range"));
                }
                let hi = self.range_end()?;
                let hi_inc = match self.next() {
                    Some(Tok::RangeEnd(inc)) => inc,
                    _ => return Err(self.err("unterminated range")),
                };
                self.boost(Node::Range {
                    field,
                    lo,
                    hi,
                    lo_inc,
                    hi_inc,
                })
            }
            Some(t) => Err(self.err(&format!("unexpected {t:?}"))),
            None => Err(self.err("unexpected end")),
        }
    }

    fn range_end(&mut self) -> Result<Option<String>, Error> {
        match self.next() {
            Some(Tok::Word { text, raw, .. }) => Ok(if raw == "*" { None } else { Some(text) }),
            Some(Tok::Quoted(s)) => Ok(Some(s)),
            _ => Err(self.err("bad range")),
        }
    }
}

/// `QueryParserBase.addClause` with OR as the default operator.
fn add_clause(clauses: &mut Vec<(Occur, Node)>, conj: Conj, m: Mod, q: Node) {
    if conj == Conj::And {
        if let Some(last) = clauses.last_mut() {
            if last.0 != Occur::MustNot {
                last.0 = Occur::Must;
            }
        }
    }
    let prohibited = m == Mod::Not;
    let required = m == Mod::Req || (conj == Conj::And && !prohibited);
    let occur = if prohibited {
        Occur::MustNot
    } else if required {
        Occur::Must
    } else {
        Occur::Should
    };
    clauses.push((occur, q));
}

/// A wildcard term as a pattern of `*`, `?` and escaped literals (`\x`).
fn wildcard_pattern(raw: &str) -> String {
    raw.to_string()
}

/// Whether a term matches a wildcard pattern (`*` any run, `?` one character, `\` escapes).
pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    #[derive(Clone, Copy, PartialEq)]
    enum P {
        Lit(char),
        One,
        Any,
    }
    let mut ps = Vec::new();
    let mut it = pattern.chars();
    while let Some(c) = it.next() {
        ps.push(match c {
            '\\' => P::Lit(it.next().unwrap_or('\\')),
            '*' => P::Any,
            '?' => P::One,
            c => P::Lit(c),
        });
    }
    let t: Vec<char> = text.chars().collect();
    // greedy matching with backtracking to the last star
    let (mut pi, mut ti) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < ps.len() && (ps[pi] == P::One || ps[pi] == P::Lit(t[ti])) {
            pi += 1;
            ti += 1;
        } else if pi < ps.len() && ps[pi] == P::Any {
            star = Some((pi, ti));
            pi += 1;
        } else if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }
    while pi < ps.len() && ps[pi] == P::Any {
        pi += 1;
    }
    pi == ps.len()
}

/// Levenshtein distance by characters, stopping past `max`.
pub fn edits_within(a: &str, b: &str, max: u8) -> bool {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let max = max as usize;
    if a.len().abs_diff(b.len()) > max {
        return false;
    }
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut cur = vec![i; b.len() + 1];
        let mut low = cur[0];
        for j in 1..=b.len() {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            cur[j] = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + cost);
            low = low.min(cur[j]);
        }
        if low > max {
            return false;
        }
        prev = cur;
    }
    prev[b.len()] <= max
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(f: Option<&str>, s: &str) -> Node {
        Node::Term {
            field: f.map(str::to_string),
            text: s.into(),
        }
    }

    #[test]
    fn basics() {
        assert_eq!(parse("*:*").unwrap(), Node::All);
        assert_eq!(parse("foo:bar").unwrap(), t(Some("foo"), "bar"));
        assert_eq!(
            parse("a b").unwrap(),
            Node::Bool(vec![(Occur::Should, t(None, "a")), (Occur::Should, t(None, "b"))])
        );
        assert_eq!(
            parse("a AND b").unwrap(),
            Node::Bool(vec![(Occur::Must, t(None, "a")), (Occur::Must, t(None, "b"))])
        );
        assert_eq!(
            parse("+a -b c").unwrap(),
            Node::Bool(vec![
                (Occur::Must, t(None, "a")),
                (Occur::MustNot, t(None, "b")),
                (Occur::Should, t(None, "c"))
            ])
        );
        assert_eq!(
            parse("a AND NOT b").unwrap(),
            Node::Bool(vec![(Occur::Must, t(None, "a")), (Occur::MustNot, t(None, "b"))])
        );
        assert_eq!(
            parse("f:(a OR b)").unwrap(),
            Node::Bool(vec![
                (Occur::Should, t(Some("f"), "a")),
                (Occur::Should, t(Some("f"), "b"))
            ])
        );
        assert_eq!(parse("sub-01").unwrap(), t(None, "sub-01"));
    }

    #[test]
    fn terms() {
        assert_eq!(
            parse("price:[0 TO 0.99]").unwrap(),
            Node::Range {
                field: Some("price".into()),
                lo: Some("0".into()),
                hi: Some("0.99".into()),
                lo_inc: true,
                hi_inc: true
            }
        );
        assert_eq!(
            parse("p:{1 TO *]").unwrap(),
            Node::Range {
                field: Some("p".into()),
                lo: Some("1".into()),
                hi: None,
                lo_inc: false,
                hi_inc: true
            }
        );
        assert_eq!(
            parse("\"hello there\"~2^3").unwrap(),
            Node::Boost(
                Box::new(Node::Phrase {
                    field: None,
                    text: "hello there".into(),
                    slop: 2
                }),
                3.0
            )
        );
        assert_eq!(
            parse("ap*").unwrap(),
            Node::Prefix {
                field: None,
                text: "ap".into()
            }
        );
        assert_eq!(
            parse("roam~1").unwrap(),
            Node::Fuzzy {
                field: None,
                text: "roam".into(),
                edits: 1
            }
        );
        assert_eq!(parse("age\\:number:22").unwrap(), t(Some("age:number"), "22"));
        assert!(parse("(a").is_err());
        assert!(parse("").is_err());
        assert!(wildcard_match("te?t*", "test123"));
        assert!(!wildcard_match("te?t", "tet"));
        assert!(wildcard_match("a\\*b", "a*b"));
        assert!(edits_within("roam", "foam", 1));
        assert!(!edits_within("roam", "fame", 1));
    }
}
