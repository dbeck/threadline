#[derive(Default)]
pub(super) struct SseParser {
    line: Vec<u8>,
    data: Vec<u8>,
    after_cr: bool,
    pub done: bool,
}

impl SseParser {
    pub fn feed(
        &mut self,
        bytes: &[u8],
        mut frame: impl FnMut(&[u8]) -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        for &byte in bytes {
            if self.done {
                break;
            }
            let skip = self.after_cr && byte == b'\n';
            self.after_cr = byte == b'\r';
            if skip {
                continue;
            }
            if !matches!(byte, b'\r' | b'\n') {
                self.line.push(byte);
                continue;
            }
            if self.line.is_empty() {
                if self.data.is_empty() {
                    continue;
                }
                self.data.pop();
                if self.data.trim_ascii() == b"[DONE]" {
                    self.done = true;
                } else {
                    frame(&self.data)?;
                }
                self.data.clear();
            } else if self.line == b"data" {
                self.data.push(b'\n');
            } else if let Some(value) = self.line.strip_prefix(b"data:") {
                self.data
                    .extend_from_slice(value.strip_prefix(b" ").unwrap_or(value));
                self.data.push(b'\n');
            }
            self.line.clear();
        }
        Ok(())
    }

    pub fn truncated(&self) -> bool {
        !self.data.is_empty() || self.line == b"data" || self.line.starts_with(b"data:")
    }
}
