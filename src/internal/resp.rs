use std::fmt::Write;

#[derive(Debug, Clone, PartialEq)]
pub enum Resp {
    Simple(String),   // +OK\r\n
    Error(String),    // -Err msg\r\n
    Integer(i64),     // :3\r\n
    Bulk(String),     // $3\r\nfoo\r\n
    NullBulk,         // $-1\r\n
    Array(Vec<Resp>), // *\r\n<items...>
    NullArray,        // *-1\r\n
}

impl Resp {
    pub fn simple(s: impl Into<String>) -> Self {
        Resp::Simple(s.into())
    }
    pub fn error(s: impl Into<String>) -> Self {
        Resp::Error(s.into())
    }
    pub fn bulk(s: impl Into<String>) -> Self {
        Resp::Bulk(s.into())
    }

    pub fn encode(&self) -> String {
        let mut out = String::new();
        self.write_to(&mut out);
        out
    }

    fn write_to(&self, out: &mut String) {
        match self {
            Resp::Simple(s) => {
                let _ = write!(out, "+{s}\r\n");
            }
            Resp::Error(msg) => {
                let _ = write!(out, "-ERR {msg}\r\n");
            }
            Resp::Integer(n) => {
                let _ = write!(out, ":{n}\r\n");
            }
            Resp::Bulk(s) => {
                let _ = write!(out, "${}\r\n{s}\r\n", s.len());
            }
            Resp::NullBulk => out.push_str("$-1\r\n"),
            Resp::Array(items) => {
                let _ = write!(out, "*{}\r\n", items.len());
                for item in items {
                    item.write_to(out);
                }
            }
            Resp::NullArray => out.push_str("*-1\r\n"),
        }
    }
}

impl From<i64> for Resp {
    fn from(n: i64) -> Self {
        Resp::Integer(n)
    }
}

impl From<usize> for Resp {
    fn from(n: usize) -> Self {
        Resp::Integer(i64::try_from(n).unwrap_or(i64::MAX))
    }
}
