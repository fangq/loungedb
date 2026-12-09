//! Document ids and `/_uuids`, as `couch_uuids` makes them: `[uuids] algorithm` is one of
//! `uuid_v7` (the default), `uuid_v4`, `random`, `sequential`, `utc_random` or `utc_id`
//! (with `utc_id_suffix`), and `[uuids] format` (`base_16`, `base_36`, `rfc9562`) applies to
//! the v4/v7 ones.

use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::couch::Couch;

/// The generator's state between calls (sequential prefix, clock sequence).
#[derive(Default)]
pub struct UuidState(Mutex<Option<State>>);

enum State {
    Sequential {
        prefix: String,
        seq: u64,
    },
    Clock {
        algorithm: String,
        suffix: String,
        clock: u64,
    },
}

fn rand_bytes<const N: usize>() -> [u8; N] {
    let mut b = [0u8; N];
    getrandom::fill(&mut b).expect("system random source");
    b
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

/// `rand:uniform(16#ffd)`: the step between sequential ids.
fn inc() -> u64 {
    let r = u16::from_le_bytes(rand_bytes::<2>()) as u64;
    1 + r % 0xffd
}

fn format(bin: [u8; 16], fmt: &str) -> String {
    match fmt {
        "base_36" => {
            let mut n = u128::from_be_bytes(bin);
            let mut digits = Vec::new();
            while n > 0 {
                digits.push(b"0123456789abcdefghijklmnopqrstuvwxyz"[(n % 36) as usize]);
                n /= 36;
            }
            digits.reverse();
            format!("{:0>25}", String::from_utf8(digits).expect("ascii"))
        }
        "rfc9562" => {
            let h = hex(&bin);
            format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])
        }
        _ => hex(&bin),
    }
}

fn v7() -> [u8; 16] {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut b = rand_bytes::<16>();
    b[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    b[6] = 0x70 | (b[6] & 0x0f);
    b[8] = 0x80 | (b[8] & 0x3f);
    b
}

fn v4() -> [u8; 16] {
    let mut b = rand_bytes::<16>();
    b[6] = 0x40 | (b[6] & 0x0f);
    b[8] = 0x80 | (b[8] & 0x3f);
    b
}

impl Couch {
    /// A new document id or `_uuids` entry.
    pub fn doc_uuid(&self) -> String {
        let setting = |k: &str| crate::node::setting(self, "uuids", k);
        let algorithm = setting("algorithm").unwrap_or_else(|| "uuid_v7".into());
        let fmt = setting("format").unwrap_or_else(|| "base_16".into());
        match algorithm.as_str() {
            "random" => hex(&rand_bytes::<16>()),
            "uuid_v4" => format(v4(), &fmt),
            "sequential" | "utc_random" | "utc_id" => {
                let mut g = self.uuid_state.0.lock().unwrap_or_else(|e| e.into_inner());
                let suffix_cfg = setting("utc_id_suffix").unwrap_or_default();
                // a changed algorithm or suffix starts over, as couch_uuids does on a config change
                let fresh = match &*g {
                    Some(State::Sequential { .. }) => algorithm != "sequential",
                    Some(State::Clock {
                        algorithm: a, suffix, ..
                    }) => *a != algorithm || *suffix != suffix_cfg,
                    None => true,
                };
                if fresh {
                    *g = Some(if algorithm == "sequential" {
                        State::Sequential {
                            prefix: hex(&rand_bytes::<13>()),
                            seq: inc(),
                        }
                    } else {
                        State::Clock {
                            algorithm: algorithm.clone(),
                            suffix: suffix_cfg,
                            clock: micros(),
                        }
                    });
                }
                match g.as_mut().expect("set") {
                    State::Sequential { prefix, seq } => {
                        let out = format!("{prefix}{:06x}", *seq);
                        if *seq >= 0xfff000 {
                            *prefix = hex(&rand_bytes::<13>());
                            *seq = inc();
                        } else {
                            *seq += inc();
                        }
                        out
                    }
                    State::Clock {
                        algorithm,
                        suffix,
                        clock,
                    } => {
                        let now = micros();
                        *clock = if now <= *clock { *clock + 1 } else { now };
                        let tail = if algorithm == "utc_id" {
                            suffix.clone()
                        } else {
                            hex(&rand_bytes::<9>())
                        };
                        format!("{:014x}{tail}", *clock)
                    }
                }
            }
            _ => format(v7(), &fmt),
        }
    }
}
