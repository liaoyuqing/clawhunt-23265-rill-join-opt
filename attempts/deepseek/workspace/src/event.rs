//! Event representation and line parsing.
//!
//! The canonical generator format (`{"s":"o","p":1,...}`) is parsed by a
//! hand-written scanner that never allocates. Anything that does not match the
//! canonical byte layout (whitespace, reordered fields, non-ASCII bytes, bad
//! numbers, ...) is delegated to a generic parser whose acceptance and error
//! behaviour mirror the original implementation exactly.

/// One input event after parsing.
#[derive(Clone, Copy, Debug)]
pub struct Event {
    pub side: u8,
    pub p: u32,
    pub q: u64,
    pub t: i64,
    pub k: u64,
    pub a: i64,
}

#[inline]
fn literal_at(line: &[u8], i: usize, lit: &[u8]) -> bool {
    line.get(i..i + lit.len()) == Some(lit)
}

#[inline]
fn parse_u64_digits(line: &[u8], start: usize) -> Option<(u64, usize)> {
    let mut i = start;
    let mut value: u64 = 0;
    while let Some(byte) = line.get(i) {
        if !byte.is_ascii_digit() {
            break;
        }
        value = value.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
        i += 1;
    }
    if i == start {
        None
    } else {
        Some((value, i))
    }
}

#[inline]
fn parse_i64_digits(line: &[u8], start: usize) -> Option<(i64, usize)> {
    let (negative, body) = if line.get(start) == Some(&b'-') {
        (true, start + 1)
    } else {
        (false, start)
    };
    let (magnitude, end) = parse_u64_digits(line, body)?;
    let value = if negative {
        if magnitude > (i64::MAX as u64) + 1 {
            return None;
        }
        if magnitude == (i64::MAX as u64) + 1 {
            i64::MIN
        } else {
            -(magnitude as i64)
        }
    } else {
        if magnitude > i64::MAX as u64 {
            return None;
        }
        magnitude as i64
    };
    Some((value, end))
}

/// Fast parser for the canonical field order and spacing emitted by `rill gen`.
///
/// Returns `None` for anything unusual so the caller can fall back to the
/// generic parser; it never accepts a line the generic parser would reject.
#[inline]
fn parse_canonical(line: &[u8]) -> Option<Event> {
    if !literal_at(line, 0, b"{\"s\":\"") {
        return None;
    }
    let mut i = 6;
    let side = match line.get(i) {
        Some(b'o') => 0u8,
        Some(b'p') => 1u8,
        _ => return None,
    };
    i += 1;
    if !literal_at(line, i, b"\",\"p\":") {
        return None;
    }
    i += 6;
    let (p, next) = parse_u64_digits(line, i)?;
    let p = u32::try_from(p).ok()?;
    i = next;
    if !literal_at(line, i, b",\"q\":") {
        return None;
    }
    i += 5;
    let (q, next) = parse_u64_digits(line, i)?;
    i = next;
    if !literal_at(line, i, b",\"t\":") {
        return None;
    }
    i += 5;
    let (t, next) = parse_i64_digits(line, i)?;
    i = next;
    if !literal_at(line, i, b",\"k\":") {
        return None;
    }
    i += 5;
    let (k, next) = parse_u64_digits(line, i)?;
    i = next;
    if !literal_at(line, i, b",\"a\":") {
        return None;
    }
    i += 5;
    let (a, next) = parse_i64_digits(line, i)?;
    i = next;
    if line.get(i) != Some(&b'}') || i + 1 != line.len() {
        return None;
    }
    Some(Event {
        side,
        p,
        q,
        t,
        k,
        a,
    })
}

/// Generic parser with the same accepted language as the baseline engine.
fn parse_generic(line: &[u8]) -> Result<Event, String> {
    let text = std::str::from_utf8(line)
        .map_err(|_| "read input: stream did not contain valid UTF-8".to_string())?;
    let body = text
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(|| "event line must be a JSON object".to_string())?;
    let mut side: Option<u8> = None;
    let mut p: Option<u32> = None;
    let mut q: Option<u64> = None;
    let mut t: Option<i64> = None;
    let mut k: Option<u64> = None;
    let mut a: Option<i64> = None;
    for field in body.split(',') {
        let (key, value) = field
            .split_once(':')
            .ok_or_else(|| "field without colon".to_string())?;
        let key = key.trim().trim_matches('"');
        let value = value.trim();
        match key {
            "s" => {
                let v = value.trim_matches('"');
                side = Some(match v {
                    "o" => 0,
                    "p" => 1,
                    other => return Err(format!("bad side {other}")),
                });
            }
            "p" => p = Some(value.parse::<u32>().map_err(|_| "bad p".to_string())?),
            "q" => q = Some(value.parse::<u64>().map_err(|_| "bad q".to_string())?),
            "t" => t = Some(value.parse::<i64>().map_err(|_| "bad t".to_string())?),
            "k" => k = Some(value.parse::<u64>().map_err(|_| "bad k".to_string())?),
            "a" => a = Some(value.parse::<i64>().map_err(|_| "bad a".to_string())?),
            other => return Err(format!("unknown field {other}")),
        }
    }
    Ok(Event {
        side: side.ok_or_else(|| "missing s".to_string())?,
        p: p.ok_or_else(|| "missing p".to_string())?,
        q: q.ok_or_else(|| "missing q".to_string())?,
        t: t.ok_or_else(|| "missing t".to_string())?,
        k: k.ok_or_else(|| "missing k".to_string())?,
        a: a.ok_or_else(|| "missing a".to_string())?,
    })
}

/// Parse one non-empty input line (trailing CR/LF already removed).
#[inline]
pub fn parse(line: &[u8]) -> Result<Event, String> {
    match parse_canonical(line) {
        Some(event) => Ok(event),
        None => parse_generic(line),
    }
}
