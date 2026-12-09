//! jdaiconv's chunked and single-payload volumes (fixtures/jdata) decode to the values
//! fixtures/jdata/gen.sh put in them, through any region.

use std::path::Path;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use lounge_jdata::{array::payloads, Layout};
use lounge_jvalue::JValue;

fn expected(i: u64, j: u64, k: u64) -> f64 {
    // round(sin(i*0.3)*cos(j*0.2)*100 + k), as Python's round (half to even)
    let x = (i as f64 * 0.3).sin() * (j as f64 * 0.2).cos() * 100.0 + k as f64;
    let r = x.round();
    if (x - x.trunc()).abs() == 0.5 && r % 2.0 != 0.0 {
        r - x.signum()
    } else {
        r
    }
}

fn volume(file: &str) -> (Layout, Vec<Vec<u8>>) {
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/jdata")
        .join(file);
    let v: JValue = serde_json::from_slice::<serde_json::Value>(&std::fs::read(p).unwrap())
        .unwrap()
        .into();
    let o = v.get("vol").unwrap().as_object().unwrap();
    let l = Layout::of(o).unwrap();
    let tiles = payloads(o)
        .iter()
        .map(|p| STANDARD.decode(p.as_str().unwrap()).unwrap())
        .collect();
    (l, tiles)
}

#[test]
fn jdai_volumes_decode() {
    for f in ["vol_zlib_chunks.json", "vol_zstd_chunks.json", "vol_zlib_single.json"] {
        let (l, tiles) = volume(f);
        for (lo, hi) in [
            ([0, 0, 0], [32, 32, 32]),
            ([3, 15, 14], [20, 17, 31]),
            ([31, 31, 31], [32, 32, 32]),
        ] {
            let bytes = l.read_region(&lo, &hi, |c| Ok(tiles[c].clone())).unwrap();
            let vals: Vec<f64> = bytes
                .chunks(8)
                .map(|b| f64::from_le_bytes(b.try_into().unwrap()))
                .collect();
            let mut n = 0;
            for i in lo[0]..hi[0] {
                for j in lo[1]..hi[1] {
                    for k in lo[2]..hi[2] {
                        assert_eq!(vals[n], expected(i, j, k), "{f} at {i},{j},{k}");
                        n += 1;
                    }
                }
            }
            assert_eq!(n, vals.len());
        }
    }
}
