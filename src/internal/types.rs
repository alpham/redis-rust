use std::{
    collections::{btree_map::Range, BTreeMap, VecDeque},
    fmt::{Display, Formatter, Result as FmtResult},
    ops::{Bound, RangeBounds},
    time::{SystemTime, UNIX_EPOCH},
};

use crate::internal::{commands::CommandError, resp::Resp};

#[derive(Debug)]
pub enum Value {
    Str(String),
    List(ListType),
    Stream(StreamType),
}

impl Display for Value {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Value::Str(s) => s.fmt(f),
            Value::List(l) => l.fmt(f),
            Value::Stream(st) => st.fmt(f),
        }
    }
}

fn wrong_type() -> CommandError {
    CommandError::WrongType("Operation against a key holding the wrong kind of value".to_string())
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::List(_) => "list",
            Value::Stream(_) => "stream",
        }
    }

    pub fn as_string_mut(&mut self) -> Result<&mut String, CommandError> {
        let Value::Str(str) = self else {
            return Err(wrong_type());
        };
        Ok(str)
    }

    pub fn as_list(&self) -> Result<&ListType, CommandError> {
        let Value::List(list) = self else {
            return Err(wrong_type());
        };
        Ok(list)
    }

    pub fn as_list_mut(&mut self) -> Result<&mut ListType, CommandError> {
        let Value::List(list) = self else {
            return Err(wrong_type());
        };
        Ok(list)
    }

    pub fn as_stream(&self) -> Result<&StreamType, CommandError> {
        let Value::Stream(stream) = self else {
            return Err(wrong_type());
        };
        Ok(stream)
    }

    pub fn as_stream_mut(&mut self) -> Result<&mut StreamType, CommandError> {
        let Value::Stream(stream) = self else {
            return Err(wrong_type());
        };
        Ok(stream)
    }
}

// StreamId implementation
/// StreamId is meant for parsing and retrieving a stream id.
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamId {
    pub millis: u64,
    pub seq: u64,
}

impl TryFrom<&str> for StreamId {
    type Error = CommandError;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        let (ms, seq) = s.split_once('-').ok_or_else(invalid_id)?;
        Ok(StreamId {
            millis: ms.parse().map_err(|_| invalid_id())?,
            seq: seq.parse().map_err(|_| invalid_id())?,
        })
    }
}

fn invalid_id() -> CommandError {
    CommandError::InvalidArgument(
        "Invalid stream ID specified as stream command argument".to_string(),
    )
}

fn exhausted_id() -> CommandError {
    CommandError::InvalidArgument(
        "The stream has exhausted the last possible ID, unable to add more items".to_string(),
    )
}

impl Display for StreamId {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{}-{}", self.millis, self.seq)
    }
}

// StreamType implementation
#[derive(Debug, Default, Clone)]
pub struct StreamType {
    entries: BTreeMap<StreamId, Vec<(String, String)>>,
}

impl Display for StreamType {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{} entries", self.entries.len())
    }
}

impl StreamType {
    ///Sequence number to use when the caller writes `<ms>-*`.
    fn next_seq(&self, millis: u64) -> Result<u64, CommandError> {
        match self.entries.last_key_value() {
            Some((last, _)) if last.millis == millis => {
                last.seq.checked_add(1).ok_or_else(exhausted_id)
            }
            Some(_) => Ok(0),
            None if millis == 0 => Ok(1),
            None => Ok(0),
        }
    }

    /// ID to use when the caller writes `*`
    fn next_auto_id(&self) -> Result<StreamId, CommandError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is before UNIX_EPOCH")
            .as_millis() as u64;

        let Some((last, _)) = self.entries.last_key_value() else {
            return Ok(StreamId {
                millis: now,
                seq: u64::from(now == 0),
            });
        };

        if last.millis < now {
            return Ok(StreamId {
                millis: now,
                seq: 0,
            });
        }

        // Clock is at or behind the top entry (same millisecond, an explicitly
        // written future ID, or a backwards clock step): keep its millis and take
        // the next sequence, carrying into millis when the sequence is exhausted.
        match last.seq.checked_add(1) {
            Some(seq) => Ok(StreamId {
                millis: last.millis,
                seq,
            }),
            None => last
                .millis
                .checked_add(1)
                .map(|millis| StreamId { millis, seq: 0 })
                .ok_or_else(exhausted_id),
        }
    }

    pub fn parse_stream_id(&self, s: &str) -> Result<StreamId, CommandError> {
        if s == "*" {
            return self.next_auto_id();
        }

        let id = match s.split_once('-') {
            Some((ms_str, "*")) => {
                let millis = ms_str.parse().map_err(|_| invalid_id())?;
                StreamId {
                    millis,
                    seq: self.next_seq(millis)?,
                }
            }
            _ => StreamId::try_from(s)?,
        };

        if id.millis == 0 && id.seq == 0 {
            return Err(CommandError::InvalidArgument(
                "The ID specified in XADD must be greater than 0-0".to_string(),
            ));
        }

        Ok(id)
    }

    pub fn add(
        &mut self,
        id: StreamId,
        fields: Vec<(String, String)>,
    ) -> Result<StreamId, CommandError> {
        if let Some((last, _)) = self.entries.last_key_value() {
            if id <= *last {
                return Err(CommandError::InvalidArgument(
                    "The ID specified in XADD is equal or smaller than the target stream top item"
                        .to_string(),
                ));
            }
        }
        self.entries.insert(id, fields);
        Ok(id)
    }

    pub fn last_id(&self) -> Option<StreamId> {
        self.entries.last_key_value().map(|(id, _)| *id)
    }

    pub fn to_resp<'a>(
        entries_range: impl Iterator<Item = (&'a StreamId, &'a Vec<(String, String)>)>,
    ) -> Resp {
        Resp::Array(
            entries_range
                .map(|(id, fields)| {
                    Resp::Array(vec![
                        Resp::bulk(id.to_string()),
                        Resp::Array(
                            fields
                                .iter()
                                .flat_map(|(n, v)| [Resp::bulk(n), Resp::bulk(v)])
                                .collect(),
                        ),
                    ])
                })
                .collect(),
        )
    }

    fn entries_bounds(
        &self,
        range: impl RangeBounds<StreamId>,
    ) -> Range<'_, StreamId, Vec<(String, String)>> {
        self.entries.range(range)
    }

    pub fn entries_range(
        &self,
        start: StreamId,
        end: StreamId,
    ) -> Range<'_, StreamId, Vec<(String, String)>> {
        if start > end {
            return self.entries_bounds(start..start);
        }

        self.entries_bounds(start..=end)
    }

    pub fn entries_after(&self, after: StreamId) -> Range<'_, StreamId, Vec<(String, String)>> {
        self.entries_bounds((Bound::Excluded(after), Bound::Unbounded))
    }
}

#[derive(Debug, Default, Clone)]
pub struct ListType {
    pub entries: VecDeque<String>,
}

impl Display for ListType {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{} entries", self.entries.len())
    }
}

impl ListType {
    pub fn to_resp<'a>(entries_range: impl IntoIterator<Item = &'a String>) -> Resp {
        Resp::Array(entries_range.into_iter().map(Resp::bulk).collect())
    }
}
