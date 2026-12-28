//! Canonical JSON Lines output writer.

use std::fs::File;
use std::io::{BufWriter, Write};

use crate::state::OutRow;

const FLUSH_AT: usize = (1 << 18) - 256;

#[inline]
fn push_u64(buf: &mut Vec<u8>, mut value: u64) {
    let mut digits = [0u8; 20];
    let mut index = digits.len();
    loop {
        index -= 1;
        digits[index] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    buf.extend_from_slice(&digits[index..]);
}

#[inline]
fn push_i64(buf: &mut Vec<u8>, value: i64) {
    if value < 0 {
        buf.push(b'-');
        push_u64(buf, value.unsigned_abs());
    } else {
        push_u64(buf, value as u64);
    }
}

/// Write rows in canonical JSON Lines format, one object per line.
pub fn write_rows(path: &str, rows: &[OutRow]) -> Result<(), String> {
    let file = File::create(path).map_err(|e| format!("create output: {e}"))?;
    let mut out = BufWriter::with_capacity(1 << 20, file);
    let mut buf: Vec<u8> = Vec::with_capacity(1 << 18);
    for row in rows {
        if buf.len() >= FLUSH_AT {
            out.write_all(&buf)
                .map_err(|e| format!("write output: {e}"))?;
            buf.clear();
        }
        buf.extend_from_slice(b"{\"w\":");
        push_u64(&mut buf, row.w);
        buf.extend_from_slice(b",\"k\":");
        push_u64(&mut buf, row.k);
        buf.extend_from_slice(b",\"p\":");
        push_u64(&mut buf, u64::from(row.p));
        buf.extend_from_slice(b",\"os\":");
        push_u64(&mut buf, row.os);
        buf.extend_from_slice(b",\"oc\":");
        push_u64(&mut buf, row.oc);
        buf.extend_from_slice(b",\"pc\":");
        push_u64(&mut buf, row.pc);
        buf.extend_from_slice(b",\"oa\":");
        push_i64(&mut buf, row.oa);
        buf.extend_from_slice(b",\"pa\":");
        push_i64(&mut buf, row.pa);
        buf.extend_from_slice(b"}\n");
    }
    out.write_all(&buf)
        .map_err(|e| format!("write output: {e}"))?;
    out.flush().map_err(|e| format!("flush output: {e}"))?;
    Ok(())
}
