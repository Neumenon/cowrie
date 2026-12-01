//! Minimal zero-dependency RFC 8259 JSON parser and serializer for JSONL manifests and adapter IPC.

use std::fmt;

#[derive(Clone, Debug, PartialEq)]
pub enum JsonVal {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(String),
    Arr(Vec<JsonVal>),
    Obj(Vec<(String, JsonVal)>),
}

impl JsonVal {
    pub fn as_obj(&self) -> Option<&[(String, JsonVal)]> {
        match self {
            Self::Obj(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_arr(&self) -> Option<&[JsonVal]> {
        match self {
            Self::Arr(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Uint(u) => Some(*u),
            Self::Int(i) if *i >= 0 => Some(*i as u64),
            _ => None,
        }
    }

    pub fn as_usize(&self) -> Option<usize> {
        self.as_u64().and_then(|u| usize::try_from(u).ok())
    }

    pub fn get(&self, key: &str) -> Option<&JsonVal> {
        self.as_obj()?
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

pub fn parse_json(input: &str) -> Result<JsonVal, String> {
    let mut p = Parser {
        b: input.as_bytes(),
        i: 0,
    };
    let val = p.parse_val(0)?;
    p.ws();
    if p.i != p.b.len() {
        return Err(format!("trailing bytes at offset {}", p.i));
    }
    Ok(val)
}

pub fn escape_json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

impl fmt::Display for JsonVal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Bool(b) => f.write_str(if *b { "true" } else { "false" }),
            Self::Int(i) => write!(f, "{}", i),
            Self::Uint(u) => write!(f, "{}", u),
            Self::Float(x) => write!(f, "{}", x),
            Self::Str(s) => f.write_str(&escape_json_str(s)),
            Self::Arr(a) => {
                f.write_str("[")?;
                for (idx, item) in a.iter().enumerate() {
                    if idx > 0 {
                        f.write_str(",")?;
                    }
                    write!(f, "{}", item)?;
                }
                f.write_str("]")
            }
            Self::Obj(o) => {
                f.write_str("{")?;
                for (idx, (k, v)) in o.iter().enumerate() {
                    if idx > 0 {
                        f.write_str(",")?;
                    }
                    write!(f, "{}:{}", escape_json_str(k), v)?;
                }
                f.write_str("}")
            }
        }
    }
}

struct Parser<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Parser<'a> {
    fn ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t' | b'\r' | b'\n') {
            self.i += 1;
        }
    }

    fn parse_val(&mut self, depth: usize) -> Result<JsonVal, String> {
        if depth > 128 {
            return Err("JSON nesting too deep".into());
        }
        self.ws();
        if self.i >= self.b.len() {
            return Err("unexpected EOF in JSON".into());
        }
        match self.b[self.i] {
            b'{' => self.parse_obj(depth + 1),
            b'[' => self.parse_arr(depth + 1),
            b'"' => Ok(JsonVal::Str(self.parse_str()?)),
            b't' => {
                if self.b[self.i..].starts_with(b"true") {
                    self.i += 4;
                    Ok(JsonVal::Bool(true))
                } else {
                    Err(format!("invalid literal at {}", self.i))
                }
            }
            b'f' => {
                if self.b[self.i..].starts_with(b"false") {
                    self.i += 5;
                    Ok(JsonVal::Bool(false))
                } else {
                    Err(format!("invalid literal at {}", self.i))
                }
            }
            b'n' => {
                if self.b[self.i..].starts_with(b"null") {
                    self.i += 4;
                    Ok(JsonVal::Null)
                } else {
                    Err(format!("invalid literal at {}", self.i))
                }
            }
            b'-' | b'0'..=b'9' => self.parse_num(),
            ch => Err(format!("unexpected byte 0x{:02x} at {}", ch, self.i)),
        }
    }

    fn parse_obj(&mut self, depth: usize) -> Result<JsonVal, String> {
        self.i += 1; // '{'
        self.ws();
        let mut out = Vec::new();
        if self.i < self.b.len() && self.b[self.i] == b'}' {
            self.i += 1;
            return Ok(JsonVal::Obj(out));
        }
        loop {
            self.ws();
            let k = self.parse_str()?;
            self.ws();
            if self.i >= self.b.len() || self.b[self.i] != b':' {
                return Err(format!("expected ':' at {}", self.i));
            }
            self.i += 1;
            let v = self.parse_val(depth)?;
            out.push((k, v));
            self.ws();
            if self.i >= self.b.len() {
                return Err("unterminated JSON object".into());
            }
            match self.b[self.i] {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    return Ok(JsonVal::Obj(out));
                }
                ch => return Err(format!("expected ',' or '}}' at {}, got 0x{:02x}", self.i, ch)),
            }
        }
    }

    fn parse_arr(&mut self, depth: usize) -> Result<JsonVal, String> {
        self.i += 1; // '['
        self.ws();
        let mut out = Vec::new();
        if self.i < self.b.len() && self.b[self.i] == b']' {
            self.i += 1;
            return Ok(JsonVal::Arr(out));
        }
        loop {
            let v = self.parse_val(depth)?;
            out.push(v);
            self.ws();
            if self.i >= self.b.len() {
                return Err("unterminated JSON array".into());
            }
            match self.b[self.i] {
                b',' => self.i += 1,
                b']' => {
                    self.i += 1;
                    return Ok(JsonVal::Arr(out));
                }
                ch => return Err(format!("expected ',' or ']' at {}, got 0x{:02x}", self.i, ch)),
            }
        }
    }

    fn parse_num(&mut self) -> Result<JsonVal, String> {
        let start = self.i;
        while self.i < self.b.len()
            && matches!(
                self.b[self.i],
                b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9'
            )
        {
            self.i += 1;
        }
        let tok = std::str::from_utf8(&self.b[start..self.i]).map_err(|e| e.to_string())?;
        if tok.contains('.') || tok.contains('e') || tok.contains('E') {
            let f = tok
                .parse::<f64>()
                .map_err(|e| format!("bad float '{}': {}", tok, e))?;
            Ok(JsonVal::Float(f))
        } else if tok.starts_with('-') {
            let v = tok
                .parse::<i64>()
                .map_err(|e| format!("bad int '{}': {}", tok, e))?;
            Ok(JsonVal::Int(v))
        } else if let Ok(u) = tok.parse::<u64>() {
            Ok(JsonVal::Uint(u))
        } else {
            Err(format!("bad number '{}'", tok))
        }
    }

    fn parse_str(&mut self) -> Result<String, String> {
        if self.i >= self.b.len() || self.b[self.i] != b'"' {
            return Err(format!("expected '\"' at {}", self.i));
        }
        self.i += 1;
        let mut s = String::new();
        while self.i < self.b.len() && self.b[self.i] != b'"' {
            if self.b[self.i] == b'\\' {
                self.i += 1;
                if self.i >= self.b.len() {
                    return Err("unterminated escape sequence".into());
                }
                match self.b[self.i] {
                    b'"' => s.push('"'),
                    b'\\' => s.push('\\'),
                    b'/' => s.push('/'),
                    b'b' => s.push('\u{0008}'),
                    b'f' => s.push('\u{000C}'),
                    b'n' => s.push('\n'),
                    b'r' => s.push('\r'),
                    b't' => s.push('\t'),
                    b'u' => {
                        if self.i + 5 > self.b.len() {
                            return Err("truncated \\u escape".into());
                        }
                        let hex = std::str::from_utf8(&self.b[self.i + 1..self.i + 5])
                            .map_err(|e| e.to_string())?;
                        let cp = u32::from_str_radix(hex, 16)
                            .map_err(|_| format!("bad \\u hex '{}'", hex))?;
                        self.i += 4;
                        if (0xD800..=0xDBFF).contains(&cp) {
                            if self.i + 7 > self.b.len() || &self.b[self.i + 1..self.i + 3] != b"\\u"
                            {
                                return Err("unpaired high surrogate in JSON string".into());
                            }
                            let hex2 = std::str::from_utf8(&self.b[self.i + 3..self.i + 7])
                                .map_err(|e| e.to_string())?;
                            let cp2 = u32::from_str_radix(hex2, 16)
                                .map_err(|_| format!("bad \\u hex '{}'", hex2))?;
                            if !(0xDC00..=0xDFFF).contains(&cp2) {
                                return Err("invalid low surrogate in JSON string".into());
                            }
                            self.i += 6;
                            let full = 0x10000 + (((cp - 0xD800) << 10) | (cp2 - 0xDC00));
                            let ch = char::from_u32(full)
                                .ok_or_else(|| "invalid unicode scalar".to_string())?;
                            s.push(ch);
                        } else {
                            let ch = char::from_u32(cp)
                                .ok_or_else(|| format!("invalid unicode scalar 0x{:x}", cp))?;
                            s.push(ch);
                        }
                    }
                    other => return Err(format!("unknown escape \\{}", other as char)),
                }
                self.i += 1;
            } else {
                let start = self.i;
                while self.i < self.b.len() && self.b[self.i] != b'"' && self.b[self.i] != b'\\' {
                    self.i += 1;
                }
                let chunk =
                    std::str::from_utf8(&self.b[start..self.i]).map_err(|e| e.to_string())?;
                s.push_str(chunk);
            }
        }
        if self.i >= self.b.len() {
            return Err("unterminated JSON string".into());
        }
        self.i += 1;
        Ok(s)
    }
}
