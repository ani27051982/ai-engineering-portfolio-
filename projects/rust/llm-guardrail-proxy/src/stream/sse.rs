// Author: Animesh Kumar Dubey

//! An incremental server-sent events parser (WHATWG event stream format): bytes arrive
//! in arbitrary chunks, possibly splitting a line or a UTF-8 character, and events come
//! out when their blank line arrives. `\n`, `\r\n` and `\r` all end a line; comment
//! lines are dropped; several `data:` lines are joined with `\n`.

/// One event.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SseEvent {
    /// The `event:` field (`None` means the default, `message`).
    pub event: Option<String>,
    /// The joined `data:` lines.
    pub data: String,
    /// The `id:` field.
    pub id: Option<String>,
}

/// The stream broke the format or a size limit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SseError {
    /// An event grew beyond the limit without ending.
    #[error("event larger than {0} bytes")]
    TooLarge(usize),
    /// A line is not UTF-8.
    #[error("event stream is not UTF-8")]
    NotUtf8,
}

/// Incremental parser.
#[derive(Debug)]
pub struct SseParser {
    buf: Vec<u8>,
    current: SseEvent,
    has_data: bool,
    pending_cr: bool,
    max_event_bytes: usize,
    event_bytes: usize,
}

impl Default for SseParser {
    fn default() -> Self {
        Self::new(1 << 20)
    }
}

impl SseParser {
    /// A parser that refuses events larger than `max_event_bytes`.
    pub fn new(max_event_bytes: usize) -> Self {
        Self {
            buf: Vec::new(),
            current: SseEvent::default(),
            has_data: false,
            pending_cr: false,
            max_event_bytes,
            event_bytes: 0,
        }
    }

    /// Feeds bytes; returns the events completed by them.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, SseError> {
        let mut out = Vec::new();
        for &b in chunk {
            if self.pending_cr {
                self.pending_cr = false;
                if b == b'\n' {
                    continue; // the \n of a \r\n pair
                }
            }
            match b {
                b'\n' | b'\r' => {
                    self.pending_cr = b == b'\r';
                    let line = std::mem::take(&mut self.buf);
                    if let Some(ev) = self.line(&line)? {
                        out.push(ev);
                    }
                }
                _ => {
                    self.buf.push(b);
                    self.event_bytes += 1;
                    if self.event_bytes > self.max_event_bytes {
                        return Err(SseError::TooLarge(self.max_event_bytes));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Ends the stream: a final event without its blank line is still delivered.
    pub fn finish(&mut self) -> Result<Option<SseEvent>, SseError> {
        if !self.buf.is_empty() {
            let line = std::mem::take(&mut self.buf);
            if let Some(ev) = self.line(&line)? {
                return Ok(Some(ev));
            }
        }
        Ok(self.dispatch())
    }

    fn dispatch(&mut self) -> Option<SseEvent> {
        self.event_bytes = 0;
        let ev = std::mem::take(&mut self.current);
        let had = std::mem::replace(&mut self.has_data, false);
        had.then_some(ev)
    }

    fn line(&mut self, line: &[u8]) -> Result<Option<SseEvent>, SseError> {
        if line.is_empty() {
            return Ok(self.dispatch());
        }
        let line = std::str::from_utf8(line).map_err(|_| SseError::NotUtf8)?;
        if line.starts_with(':') {
            return Ok(None);
        }
        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "data" => {
                if self.has_data {
                    self.current.data.push('\n');
                }
                self.current.data.push_str(value);
                self.has_data = true;
            }
            "event" => self.current.event = Some(value.to_string()),
            "id" => self.current.id = Some(value.to_string()),
            _ => {} // retry and unknown fields
        }
        Ok(None)
    }
}

/// Encodes one event (multi-line data becomes several `data:` lines).
pub fn encode(event: Option<&str>, data: &str) -> String {
    let mut s = String::with_capacity(data.len() + 32);
    if let Some(e) = event {
        s.push_str("event: ");
        s.push_str(e);
        s.push('\n');
    }
    for line in data.split('\n') {
        s.push_str("data: ");
        s.push_str(line);
        s.push('\n');
    }
    s.push('\n');
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn data(evs: &[SseEvent]) -> Vec<&str> {
        evs.iter().map(|e| e.data.as_str()).collect()
    }

    #[test]
    fn events_split_across_chunks_and_line_endings() {
        let mut p = SseParser::default();
        assert!(p.push(b"data: {\"a\"").unwrap().is_empty());
        let evs = p.push(b":1}\n\ndata: two\r\n\r\nevent: done\rdata: [DONE]\r\r").unwrap();
        assert_eq!(data(&evs), ["{\"a\":1}", "two", "[DONE]"]);
        assert_eq!(evs[2].event.as_deref(), Some("done"));
    }

    #[test]
    fn comments_multiline_data_and_ids() {
        let mut p = SseParser::default();
        let evs = p.push(b": keep-alive\n\nid: 7\ndata: a\ndata:b\nretry: 10\n\n").unwrap();
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].data, "a\nb");
        assert_eq!(evs[0].id.as_deref(), Some("7"));
    }

    #[test]
    fn utf8_split_inside_a_character_and_final_event_without_blank_line() {
        let bytes = "data: café\n\ndata: tail".as_bytes();
        let mut p = SseParser::default();
        let mut evs = Vec::new();
        for b in bytes {
            evs.extend(p.push(std::slice::from_ref(b)).unwrap());
        }
        assert_eq!(data(&evs), ["café"]);
        assert_eq!(p.finish().unwrap().unwrap().data, "tail");
    }

    #[test]
    fn limits_and_bad_bytes() {
        let mut p = SseParser::new(8);
        assert_eq!(p.push(b"data: 0123456789").unwrap_err(), SseError::TooLarge(8));
        let mut p = SseParser::default();
        assert_eq!(p.push(b"data: \xff\n").unwrap_err(), SseError::NotUtf8);
    }

    #[test]
    fn encode_round_trips() {
        let s = encode(Some("content_block_delta"), "line1\nline2");
        let evs = SseParser::default().push(s.as_bytes()).unwrap();
        assert_eq!(evs[0].event.as_deref(), Some("content_block_delta"));
        assert_eq!(evs[0].data, "line1\nline2");
    }

    proptest! {
        #[test]
        fn any_chunking_gives_the_same_events(payloads in proptest::collection::vec("[a-z0-9 {}:\"]{0,30}", 1..6), cut in 1usize..17) {
            let stream: String = payloads.iter().map(|p| encode(None, p)).collect();
            let whole = SseParser::default().push(stream.as_bytes()).unwrap();
            let mut p = SseParser::default();
            let mut pieces = Vec::new();
            for chunk in stream.as_bytes().chunks(cut) {
                pieces.extend(p.push(chunk).unwrap());
            }
            prop_assert_eq!(&whole, &pieces);
            prop_assert_eq!(whole.len(), payloads.len());
        }
    }
}
