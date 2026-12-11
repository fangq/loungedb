//! Times of documents and changes: milliseconds since 1970 (UTC), 0 for unknown, shown as
//! ISO 8601 (`2026-12-10T15:04:05.123Z`).

use std::sync::atomic::{AtomicU64, Ordering};

/// Now, in milliseconds since 1970.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// A clock that never goes back: each reading is at least the one before, so the times of
/// changes follow their sequence.
#[derive(Debug, Default)]
pub struct Clock(AtomicU64);

impl Clock {
    /// Now, or the last reading when the system clock went back.
    pub fn now(&self) -> u64 {
        let t = now_ms();
        let before = self.0.fetch_max(t, Ordering::AcqRel);
        t.max(before)
    }

    /// A time already used (from the store, when it opens): later readings are not earlier.
    pub fn seen(&self, t: u64) {
        self.0.fetch_max(t, Ordering::AcqRel);
    }
}

/// Year, month, day of a day count since 1970 (Howard Hinnant's `civil_from_days`).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// Days since 1970 of a date (`days_from_civil`).
fn days(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = i64::from(if m > 2 { m - 3 } else { m + 9 });
    let doy = (153 * mp + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `2026-12-10T15:04:05.123Z`.
pub fn iso(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let (y, mo, d) = civil(secs.div_euclid(86_400));
    let s = secs.rem_euclid(86_400);
    format!(
        "{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z",
        s / 3600,
        s / 60 % 60,
        s % 60,
        ms % 1000
    )
}

/// A time given as ISO 8601: a date (`2026-12-10`, midnight UTC), or a date and time
/// (`T` or a space between) with optional fractions and a `Z` or `±hh:mm` offset (none: UTC).
/// A plain number is milliseconds since 1970.
pub fn parse(t: &str) -> Option<u64> {
    let t = t.trim();
    if !t.is_empty() && t.bytes().all(|c| c.is_ascii_digit()) {
        return t.parse().ok();
    }
    let num = |s: &str| -> Option<u32> {
        (!s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))
            .then(|| s.parse().ok())
            .flatten()
    };
    let (date, rest) = t.split_at(t.len().min(10));
    let mut parts = date.split('-');
    let y = num(parts.next()?)? as i64;
    let mo = num(parts.next()?)?;
    let d = num(parts.next()?)?;
    if parts.next().is_some() || date.len() != 10 || !(1..=12).contains(&mo) || !(1..=31).contains(&d) {
        return None;
    }
    let mut ms = days(y, mo, d) * 86_400_000;
    if !rest.is_empty() {
        let rest = rest.strip_prefix(['T', 't', ' '])?;
        // the offset: Z, or +hh:mm / -hh:mm after the time
        let (clock, offset) = if let Some(c) = rest.strip_suffix(['Z', 'z']) {
            (c, 0i64)
        } else if let Some(i) = rest.rfind(['+', '-']) {
            let (c, o) = rest.split_at(i);
            let sign = if o.starts_with('-') { -1 } else { 1 };
            let o = &o[1..];
            let (oh, om) = o.split_once(':').unwrap_or((o.get(..2)?, o.get(2..).unwrap_or("00")));
            (c, sign * (i64::from(num(oh)?) * 60 + i64::from(num(om)?)) * 60_000)
        } else {
            (rest, 0)
        };
        let (hms, frac) = clock.split_once('.').unwrap_or((clock, ""));
        let mut f = hms.split(':');
        let h = num(f.next()?)?;
        let mi = num(f.next()?)?;
        let s = f.next().map_or(Some(0), num)?;
        if f.next().is_some() || h > 23 || mi > 59 || s > 60 {
            return None;
        }
        let frac_ms = if frac.is_empty() {
            0
        } else {
            let digits = num(frac).map(|_| frac)?;
            let mut three: String = digits.chars().take(3).collect();
            while three.len() < 3 {
                three.push('0');
            }
            i64::from(num(&three)?)
        };
        ms += i64::from(h) * 3_600_000 + i64::from(mi) * 60_000 + i64::from(s) * 1000 + frac_ms - offset;
    }
    u64::try_from(ms).ok()
}

/// A span back from now (`30s`, `15m`, `2h`, `7d`, `1w`; a leading `-` is allowed), in
/// milliseconds; fractions too (`1.5h`).
pub fn parse_ago(t: &str) -> Option<u64> {
    let t = t.trim();
    let t = t.strip_prefix('-').unwrap_or(t);
    let unit = t.chars().last()?;
    let per: f64 = match unit {
        's' => 1e3,
        'm' => 6e4,
        'h' => 3.6e6,
        'd' => 8.64e7,
        'w' => 6.048e8,
        _ => return None,
    };
    let n = &t[..t.len() - 1];
    if n.is_empty() || !n.bytes().all(|c| c.is_ascii_digit() || c == b'.') {
        return None;
    }
    let n: f64 = n.parse().ok()?;
    Some((n * per) as u64)
}

/// A time as `since_time` takes it: [`parse`], or a span back from now ([`parse_ago`]).
pub fn parse_since(t: &str) -> Option<u64> {
    parse(t).or_else(|| parse_ago(t).map(|ago| now_ms().saturating_sub(ago)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_round_trip() {
        for ms in [0, 1, 951_782_400_000, 1_796_904_245_123, 4_102_444_799_999] {
            assert_eq!(parse(&iso(ms)), Some(ms), "{}", iso(ms));
        }
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        // 2000-02-29 (a leap day) at noon
        assert_eq!(iso(951_825_600_000), "2000-02-29T12:00:00.000Z");
        assert_eq!(parse("2000-02-29"), Some(951_782_400_000));
        assert_eq!(parse("2000-02-29T12:00"), Some(951_825_600_000));
        assert_eq!(parse("2000-02-29 13:30:00+01:30"), Some(951_825_600_000));
        assert_eq!(parse("2000-02-29T07:00:00.5-05:00"), Some(951_825_600_500));
        assert_eq!(parse("951825600000"), Some(951_825_600_000));
        for bad in [
            "",
            "2000-13-01",
            "2000-02-29T25:00",
            "yesterday",
            "2000-02-29T12:00:00Q",
            "1969-12-31",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn spans_back_from_now() {
        assert_eq!(parse_ago("30s"), Some(30_000));
        assert_eq!(parse_ago("-15m"), Some(900_000));
        assert_eq!(parse_ago("2h"), Some(7_200_000));
        assert_eq!(parse_ago("1.5h"), Some(5_400_000));
        assert_eq!(parse_ago("7d"), Some(604_800_000));
        assert_eq!(parse_ago("1w"), Some(604_800_000));
        for bad in ["", "h", "2x", "-", "2 h", "1e3s"] {
            assert_eq!(parse_ago(bad), None, "{bad}");
        }
        let t = parse_since("-1h").unwrap();
        assert!(now_ms() - t >= 3_600_000 && now_ms() - t < 3_700_000);
        assert_eq!(parse_since("2000-01-01"), Some(946_684_800_000));
    }

    #[test]
    fn clock_never_goes_back() {
        let c = Clock::default();
        c.seen(u64::MAX / 2);
        assert_eq!(c.now(), u64::MAX / 2);
        let c = Clock::default();
        let a = c.now();
        assert!(c.now() >= a);
    }
}
