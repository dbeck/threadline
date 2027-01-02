#[derive(Default)]
pub(super) struct SseParser {
    raw: Vec<u8>,
    line: Vec<u8>,
    data: Vec<u8>,
    after_cr: bool,
    /// The lines of this frame end with CR LF.
    crlf: bool,
    /// The frame is complete except for its last LF.
    awaits_lf: bool,
    pub done: bool,
}

impl SseParser {
    /// Calls `frame` with the bytes of each frame and its data. Comments and the
    /// `[DONE]` marker have no data. `end` means that no more bytes follow.
    pub fn feed(
        &mut self,
        bytes: &[u8],
        end: bool,
        mut frame: impl FnMut(&[u8], Option<&[u8]>) -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        for &byte in bytes {
            if self.awaits_lf {
                if byte == b'\n' {
                    self.raw.push(byte);
                    self.after_cr = false;
                }
                self.end_frame(&mut frame)?;
                if byte == b'\n' {
                    continue;
                }
            }
            if self.done {
                break;
            }
            self.raw.push(byte);
            let skip = self.after_cr && byte == b'\n';
            self.after_cr = byte == b'\r';
            if skip {
                self.crlf = true;
                continue;
            }
            if !matches!(byte, b'\r' | b'\n') {
                self.line.push(byte);
                continue;
            }
            if self.line.is_empty() {
                if self.raw.trim_ascii().is_empty() {
                    continue;
                }
                if byte == b'\r' && self.crlf {
                    self.awaits_lf = true;
                } else {
                    self.end_frame(&mut frame)?;
                }
            } else if self.line == b"data" {
                self.data.push(b'\n');
            } else if let Some(value) = self.line.strip_prefix(b"data:") {
                self.data
                    .extend_from_slice(value.strip_prefix(b" ").unwrap_or(value));
                self.data.push(b'\n');
            }
            self.line.clear();
        }
        if end && self.awaits_lf {
            self.end_frame(&mut frame)?;
        }
        Ok(())
    }

    fn end_frame(
        &mut self,
        mut frame: impl FnMut(&[u8], Option<&[u8]>) -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        self.awaits_lf = false;
        self.crlf = false;
        let raw = std::mem::take(&mut self.raw);
        let data = std::mem::take(&mut self.data);
        let data = data.strip_suffix(b"\n");
        if data.is_some_and(|data| data.trim_ascii() == b"[DONE]") {
            self.done = true;
        }
        frame(&raw, data.filter(|_| !self.done))
    }

    /// The bytes of a frame that did not end.
    pub fn rest(&self) -> &[u8] {
        &self.raw
    }

    pub fn truncated(&self) -> bool {
        !self.data.is_empty() || self.line == b"data" || self.line.starts_with(b"data:")
    }
}
