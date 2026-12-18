use std::io::{self, Write};

use anyhow::{Context, Result, bail};
use flate2::write::{MultiGzDecoder, ZlibDecoder};
use threadline_store::raw::{ContentWriter, RawContentHeaders, RawHeaderValue};
use threadline_transport::events::ContentHeaders;

type Destination<'a> = Box<dyn ContentWriter + 'a>;

pub fn writer<'a>(
    method: &str,
    status: Option<u16>,
    headers: &RawContentHeaders,
    output: &'a mut dyn Write,
) -> Result<Destination<'a>> {
    ContentEncoding::from_raw(headers)?.decoder(method, status, Box::new(output))
}

pub struct ContentEncoding {
    tokens: Vec<String>,
}

impl ContentEncoding {
    pub fn from_headers(headers: &ContentHeaders) -> Result<Self> {
        Self::parse(
            headers
                .content_encoding
                .iter()
                .map(|v| std::str::from_utf8(v.as_bytes()).context("non-UTF-8 Content-Encoding")),
        )
    }

    pub fn from_raw(headers: &RawContentHeaders) -> Result<Self> {
        Self::parse(headers.content_encoding.iter().map(|v| match v {
            RawHeaderValue::Text(text) => Ok(text.as_str()),
            RawHeaderValue::Octets(_) => bail!("non-UTF-8 Content-Encoding"),
        }))
    }

    fn parse<'a>(fields: impl Iterator<Item = Result<&'a str>>) -> Result<Self> {
        let mut tokens = Vec::new();
        for field in fields {
            for element in field?.split(',') {
                let token = element.trim_matches([' ', '\t']);
                if !token.is_empty() {
                    tokens.push(token.to_ascii_lowercase());
                }
            }
        }
        Ok(Self { tokens })
    }

    pub(crate) fn is_identity(&self) -> bool {
        self.tokens.iter().all(|token| token == "identity")
    }

    pub fn normalized(&self) -> Option<String> {
        (!self.tokens.is_empty()).then(|| self.tokens.join(", "))
    }

    /// Pass no status for uploads. Call finish even after receiving the last
    /// decoded bytes, since a missing trailer can invalidate the stream.
    pub fn decoder<'a>(
        &self,
        method: &str,
        status: Option<u16>,
        mut destination: Destination<'a>,
    ) -> Result<Destination<'a>> {
        let bodyless = status.is_some_and(|code| bodyless(method, code));
        for token in &self.tokens {
            let coding = match token.as_str() {
                "identity" => continue,
                "gzip" | "x-gzip" => Coding::Gzip,
                "deflate" => Coding::Deflate,
                "br" => Coding::Brotli,
                "zstd" => Coding::Zstd,
                _ => bail!("invalid or unsupported Content-Encoding {token:?}"),
            };
            if !bodyless {
                // Wrapping in header order sends the bytes to the last coding first.
                destination = Box::new(coding.decoder(destination)?);
            }
        }
        if bodyless {
            return Ok(Box::new(Decoder::Bodyless(destination)));
        }
        Ok(destination)
    }
}

pub(crate) fn bodyless(method: &str, status: u16) -> bool {
    method == "HEAD" || matches!(status, 100..=199 | 204 | 304)
}

enum Coding {
    Gzip,
    Deflate,
    Brotli,
    Zstd,
}

impl Coding {
    fn decoder(self, output: Destination<'_>) -> io::Result<Decoder<'_>> {
        Ok(match self {
            Self::Gzip => Decoder::Gzip(MultiGzDecoder::new(output)),
            Self::Deflate => Decoder::Deflate(ZlibDecoder::new(output)),
            Self::Brotli => {
                Decoder::Brotli(Box::new(brotli::DecompressorWriter::new(output, 4096)))
            }
            Self::Zstd => Decoder::Zstd(zstd::stream::write::Decoder::new(output)?),
        })
    }
}

enum Decoder<'a> {
    Bodyless(Destination<'a>),
    Gzip(MultiGzDecoder<Destination<'a>>),
    Deflate(ZlibDecoder<Destination<'a>>),
    Brotli(Box<brotli::DecompressorWriter<Destination<'a>>>),
    Zstd(zstd::stream::write::Decoder<'static, Destination<'a>>),
}

impl Write for Decoder<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let written = match self {
            Self::Bodyless(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unexpected bytes in a bodyless response",
                ));
            }
            Self::Gzip(d) => d.write(bytes),
            Self::Deflate(d) => d.write(bytes),
            Self::Brotli(d) => d.write(bytes),
            Self::Zstd(d) => d.write(bytes),
        }?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "trailing bytes after compressed stream",
            ));
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Bodyless(d) => d.flush(),
            Self::Gzip(d) => d.flush(),
            Self::Deflate(d) => d.flush(),
            Self::Brotli(d) => d.flush(),
            Self::Zstd(d) => d.flush(),
        }
    }
}

impl ContentWriter for Decoder<'_> {
    fn finish(self: Box<Self>) -> io::Result<()> {
        let next = match *self {
            Self::Bodyless(d) => d,
            Self::Gzip(d) => d.finish()?,
            Self::Deflate(d) => d.finish()?,
            Self::Brotli(d) => d.into_inner().map_err(|_| {
                io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete Brotli stream")
            })?,
            Self::Zstd(d) => d.finish()?,
        };
        next.finish()
    }
}

#[cfg(test)]
mod tests;
