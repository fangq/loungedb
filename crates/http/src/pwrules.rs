//! `[couch_httpd_auth] password_regexp`: requirements a new `_users` password must meet
//! (`couch_users_db:validate_password/1`). The setting is an Erlang list of regular
//! expressions, each alone or with a reason: `[{".{10,}"}, {"[A-Z]+", "Need a capital."}, "\\d+"]`.

/// The message of a password that meets no requirement (and the start of one with a reason).
const NOT_CONFORMING: &str = "Password does not conform to requirements.";
/// A setting that cannot be read refuses every password, as CouchDB does.
const SERVER_ERROR: &str = "Server cannot hash passwords at this time.";

/// One requirement: a regular expression and the reason given when it does not match.
type Rule = (String, Option<String>);

/// Parses the Erlang term: a list of strings and of 1- or 2-tuples of strings.
fn parse(text: &str) -> Option<Vec<Rule>> {
    let b: Vec<char> = text.chars().collect();
    let mut i = 0;
    let skip = |i: &mut usize| {
        while *i < b.len() && b[*i].is_whitespace() {
            *i += 1;
        }
    };
    let string = |i: &mut usize| -> Option<String> {
        skip(i);
        if b.get(*i) != Some(&'"') {
            return None;
        }
        *i += 1;
        let mut out = String::new();
        while let Some(&c) = b.get(*i) {
            *i += 1;
            match c {
                '"' => return Some(out),
                '\\' => {
                    let e = *b.get(*i)?;
                    *i += 1;
                    out.push(match e {
                        'n' => '\n',
                        't' => '\t',
                        e => e,
                    });
                }
                c => out.push(c),
            }
        }
        None
    };
    skip(&mut i);
    if b.get(i) != Some(&'[') {
        return None;
    }
    i += 1;
    let mut rules = Vec::new();
    loop {
        skip(&mut i);
        match b.get(i) {
            Some(']') => {
                i += 1;
                break;
            }
            Some('{') => {
                i += 1;
                let re = string(&mut i)?;
                skip(&mut i);
                let reason = if b.get(i) == Some(&',') {
                    i += 1;
                    Some(string(&mut i)?)
                } else {
                    None
                };
                skip(&mut i);
                if b.get(i) != Some(&'}') {
                    return None;
                }
                i += 1;
                rules.push((re, reason));
            }
            Some('"') => rules.push((string(&mut i)?, None)),
            _ => return None,
        }
        skip(&mut i);
        match b.get(i) {
            Some(',') => i += 1,
            Some(']') => {}
            _ => return None,
        }
    }
    skip(&mut i);
    (i == b.len()).then_some(rules)
}

/// Checks a new password against the setting; the error is CouchDB's (status, error, reason).
pub fn check(setting: Option<&str>, password: &str) -> Result<(), (u16, &'static str, String)> {
    let text = match setting.map(str::trim) {
        None | Some("") | Some("[]") => return Ok(()),
        Some(t) => t,
    };
    let rules = parse(text).ok_or((403, "forbidden", SERVER_ERROR.to_string()))?;
    for (re, reason) in rules {
        let re = regex::Regex::new(&re).map_err(|_| (403, "forbidden", SERVER_ERROR.to_string()))?;
        if !re.is_match(password) {
            let msg = match reason.filter(|r| !r.is_empty()) {
                Some(r) => format!("{NOT_CONFORMING} {r}"),
                None => NOT_CONFORMING.to_string(),
            };
            return Err((400, "bad_request", msg));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requirements() {
        let setting =
            r#"[{".{10,}"}, {"[A-Z]+", "Requirement 2."}, {"[a-z]+", ""}, {"\\d+", "Req 4."}, "[!\.,\(\)]+"]"#;
        let err = |p: &str| check(Some(setting), p).unwrap_err().2;
        assert_eq!(err("funnybone"), NOT_CONFORMING);
        assert_eq!(err("funnnnnybone"), format!("{NOT_CONFORMING} Requirement 2."));
        assert_eq!(err("FUNNNNNYBONE"), NOT_CONFORMING);
        assert_eq!(err("FunnnnnyBone"), format!("{NOT_CONFORMING} Req 4."));
        assert_eq!(err("FunnnnnyBone1"), NOT_CONFORMING);
        check(Some(setting), "FunnnnnyBone1.").unwrap();
        check(None, "x").unwrap();
        check(Some("[]"), "x").unwrap();
        assert_eq!(check(Some("not a list"), "x").unwrap_err().0, 403);
        assert_eq!(check(Some("[{\"(\"}]"), "x").unwrap_err().0, 403);
        assert_eq!(check(Some("[{1}]"), "x").unwrap_err().0, 403);
    }
}
