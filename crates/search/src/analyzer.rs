//! Analyzers: how text becomes the terms indexed and searched, after Lucene's (CouchDB's
//! search runs Lucene in Clouseau or Nouveau).
//!
//! - `standard`: words by Unicode's rules (UAX #29, as Lucene's `StandardTokenizer`),
//!   lowercased; for `_search` (Clouseau's Lucene 4) English stop words are left out too, for
//!   `_nouveau` (Lucene 9) they are kept, as each one's `StandardAnalyzer` does.
//! - `classic`, `email`: as `standard` (Lucene's keep e-mail addresses and host names whole).
//! - `keyword`: the whole text, one term.
//! - `simple`: runs of letters, lowercased. `whitespace`: what spaces separate, unchanged.
//! - a language (`english`, `german`, ...): `standard`'s words, lowercased, that language's
//!   stop words left out and the rest stemmed (Snowball), where both exist; else words only.
//!
//! An analyzer is given as a name, `{"name": .., "stopwords": [..]}`, or (`_search`)
//! `{"name": "perfield", "default": .., "fields": {field: analyzer}}`.

use std::collections::HashMap;
use std::sync::Arc;

use lounge_jvalue::JValue;
use tantivy::tokenizer::{
    Language, LowerCaser, RemoveLongFilter, Stemmer, StopWordFilter, TextAnalyzer, Token, TokenStream, Tokenizer,
};
use unicode_segmentation::UnicodeSegmentation;

use crate::Error;

/// Longest term kept (Lucene's `StandardAnalyzer` default).
const MAX_TOKEN: usize = 255;

/// Which search API an index serves: they differ in a few defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Flavor {
    /// `_search` (Clouseau, dreyfus).
    Search,
    /// `_nouveau`.
    Nouveau,
}

/// How text is cut into words.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Cut {
    Words,
    Whole,
    Letters,
    Spaces,
}

/// An analyzer, by what it does (two specs that do the same are equal).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Analyzer {
    cut: Cut,
    lower: bool,
    /// Stop words of a language.
    stop_lang: Option<LangKey>,
    /// Stop words given.
    stop_words: Option<Vec<String>>,
    stem: Option<LangKey>,
}

/// A [`Language`] that can be hashed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct LangKey(u8);

const LANGS: &[(&str, Language)] = &[
    ("arabic", Language::Arabic),
    ("danish", Language::Danish),
    ("dutch", Language::Dutch),
    ("english", Language::English),
    ("finnish", Language::Finnish),
    ("french", Language::French),
    ("german", Language::German),
    ("greek", Language::Greek),
    ("hungarian", Language::Hungarian),
    ("italian", Language::Italian),
    ("norwegian", Language::Norwegian),
    ("portuguese", Language::Portuguese),
    ("romanian", Language::Romanian),
    ("russian", Language::Russian),
    ("spanish", Language::Spanish),
    ("swedish", Language::Swedish),
    ("tamil", Language::Tamil),
    ("turkish", Language::Turkish),
];

/// Languages Lucene analyzes that have no stemmer here: their words, lowercased.
const WORDS_ONLY: &[&str] = &[
    "armenian",
    "basque",
    "brazilian",
    "bulgarian",
    "catalan",
    "chinese",
    "cjk",
    "czech",
    "galician",
    "hindi",
    "indonesian",
    "irish",
    "japanese",
    "latvian",
    "persian",
    "polish",
    "thai",
];

fn lang(k: LangKey) -> Language {
    LANGS[k.0 as usize].1
}

impl Analyzer {
    /// An analyzer by name.
    pub fn named(name: &str, flavor: Flavor) -> Result<Analyzer, Error> {
        let base = Analyzer {
            cut: Cut::Words,
            lower: true,
            stop_lang: None,
            stop_words: None,
            stem: None,
        };
        let english = LangKey(LANGS.iter().position(|(n, _)| *n == "english").unwrap_or(0) as u8);
        Ok(match name {
            "standard" | "classic" | "email" => Analyzer {
                stop_lang: (flavor == Flavor::Search).then_some(english),
                ..base
            },
            "keyword" => Analyzer {
                cut: Cut::Whole,
                lower: false,
                ..base
            },
            "simple" => Analyzer {
                cut: Cut::Letters,
                ..base
            },
            "whitespace" => Analyzer {
                cut: Cut::Spaces,
                lower: false,
                ..base
            },
            _ => {
                if let Some(i) = LANGS.iter().position(|(n, _)| *n == name) {
                    let k = LangKey(i as u8);
                    let has_stop = StopWordFilter::new(lang(k)).is_some();
                    Analyzer {
                        stop_lang: has_stop.then_some(k),
                        stem: Some(k),
                        ..base
                    }
                } else if WORDS_ONLY.contains(&name) {
                    base
                } else {
                    return Err(Error::BadRequest(format!("Unsupported analyzer: {name}")));
                }
            }
        })
    }

    /// An analyzer as a design document gives it: a name or `{"name", "stopwords"}`.
    pub fn from_json(v: &JValue, flavor: Flavor) -> Result<Analyzer, Error> {
        match v {
            JValue::Str(s) => Analyzer::named(s, flavor),
            JValue::Object(o) => {
                let name = match o.get("name") {
                    Some(JValue::Str(s)) => s.as_ref(),
                    None => "standard",
                    _ => return Err(Error::BadRequest("analyzer name must be a string".into())),
                };
                let mut a = Analyzer::named(name, flavor)?;
                match o.get("stopwords") {
                    None => {}
                    Some(JValue::Array(list)) => {
                        let mut words = Vec::new();
                        for w in list {
                            match w {
                                JValue::Str(s) => words.push(s.to_string()),
                                _ => return Err(Error::BadRequest("stopwords must be strings".into())),
                            }
                        }
                        // given stop words replace the language's
                        a.stop_lang = None;
                        a.stop_words = Some(words);
                    }
                    Some(_) => return Err(Error::BadRequest("stopwords must be a list of strings".into())),
                }
                Ok(a)
            }
            _ => Err(Error::BadRequest("analyzer must be a string or an object".into())),
        }
    }

    /// Whether the analyzer leaves text as it is, one term (`keyword`).
    pub fn is_keyword(&self) -> bool {
        self.cut == Cut::Whole && !self.lower && self.stem.is_none()
    }

    /// The tantivy analyzer doing the same.
    pub fn text_analyzer(&self) -> TextAnalyzer {
        let mut b = TextAnalyzer::builder(Cutter(self.cut)).dynamic();
        b = b.filter_dynamic(RemoveLongFilter::limit(MAX_TOKEN + 1));
        if self.lower {
            b = b.filter_dynamic(LowerCaser);
        }
        if let Some(k) = self.stop_lang {
            if let Some(f) = StopWordFilter::new(lang(k)) {
                b = b.filter_dynamic(f);
            }
        }
        if let Some(w) = &self.stop_words {
            b = b.filter_dynamic(StopWordFilter::remove(w.clone()));
        }
        if let Some(k) = self.stem {
            b = b.filter_dynamic(Stemmer::new(lang(k)));
        }
        b.build()
    }

    /// The terms of a text, in order.
    pub fn terms(&self, text: &str) -> Vec<String> {
        self.terms_at(text).into_iter().map(|(t, _, _)| t).collect()
    }

    /// The terms of a text with their positions and byte offsets.
    pub fn terms_at(&self, text: &str) -> Vec<(String, usize, (usize, usize))> {
        let mut a = self.text_analyzer();
        let mut s = a.token_stream(text);
        let mut out = Vec::new();
        while s.advance() {
            let t = s.token();
            out.push((t.text.clone(), t.position, (t.offset_from, t.offset_to)));
        }
        out
    }
}

/// The analyzers of an index: a default and some by field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Analyzers {
    pub default: Analyzer,
    pub fields: HashMap<String, Analyzer>,
}

impl Analyzers {
    /// `_search`'s `analyzer` member (missing: `standard`).
    pub fn from_search(v: Option<&JValue>) -> Result<Analyzers, Error> {
        Analyzers::from_analyzer(v, Flavor::Search)
    }

    /// An `analyzer` member (a name, an object, or `perfield`), as `_search` and Mango's
    /// indexes of both kinds give it.
    pub fn from_analyzer(v: Option<&JValue>, flavor: Flavor) -> Result<Analyzers, Error> {
        match v {
            None => Ok(Analyzers {
                default: Analyzer::named("standard", flavor)?,
                fields: HashMap::new(),
            }),
            Some(JValue::Object(o)) if matches!(o.get("name"), Some(JValue::Str(s)) if &**s == "perfield") => {
                let default = match o.get("default") {
                    Some(d) => Analyzer::from_json(d, flavor)?,
                    None => Analyzer::named("standard", flavor)?,
                };
                let mut fields = HashMap::new();
                match o.get("fields") {
                    None => {}
                    Some(JValue::Object(f)) => {
                        for (k, v) in f {
                            fields.insert(k.to_string(), Analyzer::from_json(v, flavor)?);
                        }
                    }
                    Some(_) => return Err(Error::BadRequest("perfield analyzer fields must be an object".into())),
                }
                Ok(Analyzers { default, fields })
            }
            Some(v) => Ok(Analyzers {
                default: Analyzer::from_json(v, flavor)?,
                fields: HashMap::new(),
            }),
        }
    }

    /// `_nouveau`'s `default_analyzer` and `field_analyzers`.
    pub fn from_nouveau(default: Option<&JValue>, fields: Option<&JValue>) -> Result<Analyzers, Error> {
        let flavor = Flavor::Nouveau;
        let default = match default {
            Some(d) => Analyzer::from_json(d, flavor)?,
            None => Analyzer::named("standard", flavor)?,
        };
        let mut map = HashMap::new();
        match fields {
            None | Some(JValue::Null) => {}
            Some(JValue::Object(f)) => {
                for (k, v) in f {
                    map.insert(k.to_string(), Analyzer::from_json(v, flavor)?);
                }
            }
            Some(_) => return Err(Error::BadRequest("field_analyzers must be an object".into())),
        }
        Ok(Analyzers { default, fields: map })
    }

    /// The analyzer of a field.
    pub fn of(&self, field: &str) -> &Analyzer {
        self.fields.get(field).unwrap_or(&self.default)
    }

    /// Every distinct analyzer, the default first.
    pub fn distinct(&self) -> Vec<Analyzer> {
        let mut out = vec![self.default.clone()];
        let mut names: Vec<&String> = self.fields.keys().collect();
        names.sort();
        for n in names {
            let a = &self.fields[n];
            if !out.contains(a) {
                out.push(a.clone());
            }
        }
        out
    }
}

/// `_search_analyze` and `_nouveau_analyze`: the terms an analyzer makes of a text.
pub fn analyze(analyzer: &JValue, text: &str, flavor: Flavor) -> Result<Vec<String>, Error> {
    Ok(Analyzer::from_json(analyzer, flavor)?.terms(text))
}

/// The tokenizer under the filters.
#[derive(Clone)]
struct Cutter(Cut);

/// Tokens cut beforehand.
pub struct Cuts {
    tokens: Vec<Token>,
    at: usize,
}

impl TokenStream for Cuts {
    fn advance(&mut self) -> bool {
        if self.at < self.tokens.len() {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn token(&self) -> &Token {
        &self.tokens[self.at - 1]
    }
    fn token_mut(&mut self) -> &mut Token {
        &mut self.tokens[self.at - 1]
    }
}

fn token(text: &str, from: usize, position: usize) -> Token {
    Token {
        offset_from: from,
        offset_to: from + text.len(),
        position,
        text: text.to_string(),
        position_length: 1,
    }
}

impl Tokenizer for Cutter {
    type TokenStream<'a> = Cuts;
    fn token_stream<'a>(&'a mut self, text: &'a str) -> Cuts {
        let mut tokens = Vec::new();
        match self.0 {
            Cut::Whole => {
                if !text.is_empty() {
                    tokens.push(token(text, 0, 0));
                }
            }
            Cut::Words => {
                for (i, w) in text.unicode_word_indices() {
                    let n = tokens.len();
                    tokens.push(token(w, i, n));
                }
            }
            Cut::Letters => {
                let mut start = None;
                for (i, c) in text.char_indices().chain(std::iter::once((text.len(), ' '))) {
                    match (c.is_alphabetic(), start) {
                        (true, None) => start = Some(i),
                        (false, Some(s)) => {
                            let n = tokens.len();
                            tokens.push(token(&text[s..i], s, n));
                            start = None;
                        }
                        _ => {}
                    }
                }
            }
            Cut::Spaces => {
                let mut start = None;
                for (i, c) in text.char_indices().chain(std::iter::once((text.len(), ' '))) {
                    match (c.is_whitespace(), start) {
                        (false, None) => start = Some(i),
                        (true, Some(s)) => {
                            let n = tokens.len();
                            tokens.push(token(&text[s..i], s, n));
                            start = None;
                        }
                        _ => {}
                    }
                }
            }
        }
        Cuts { tokens, at: 0 }
    }
}

/// Shared, as tantivy's tokenizer manager keeps analyzers by name.
pub type Shared = Arc<Analyzers>;

#[cfg(test)]
mod tests {
    use super::*;

    fn a(name: &str, f: Flavor) -> Analyzer {
        Analyzer::named(name, f).unwrap()
    }

    #[test]
    fn standard_by_flavor() {
        // Nouveau's (Lucene 9) keeps stop words, Clouseau's (Lucene 4) drops them
        assert_eq!(a("standard", Flavor::Nouveau).terms("hello there"), ["hello", "there"]);
        assert_eq!(
            a("standard", Flavor::Search).terms("Hello there, World"),
            ["hello", "world"]
        );
        assert_eq!(
            a("standard", Flavor::Nouveau).terms("don't 3.14 U.S.A"),
            ["don't", "3.14", "u.s.a"]
        );
    }

    #[test]
    fn others() {
        assert_eq!(a("keyword", Flavor::Search).terms("Hello There"), ["Hello There"]);
        assert_eq!(a("simple", Flavor::Search).terms("it's A1b"), ["it", "s", "a", "b"]);
        assert_eq!(a("whitespace", Flavor::Search).terms(" Hi  there "), ["Hi", "there"]);
        assert_eq!(a("english", Flavor::Search).terms("The running dogs"), ["run", "dog"]);
        assert!(Analyzer::named("klingon", Flavor::Search).is_err());
        let custom = Analyzer::from_json(
            &serde_json::from_str::<serde_json::Value>(r#"{"name":"standard","stopwords":["hello"]}"#)
                .unwrap()
                .into(),
            Flavor::Search,
        )
        .unwrap();
        assert_eq!(custom.terms("hello the world"), ["the", "world"]);
    }
}
