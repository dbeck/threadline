use std::io::{self, Write};

use anyhow::{Result, bail};
use flate2::write::{MultiGzDecoder, ZlibDecoder};
use threadline_store::raw::{ContentWriter, RawContentHeaders, RawHeaderValue};

type Destination<'a> = Box<dyn ContentWriter + 'a>;

pub(super) fn writer<'a>(
    method: &str,
    status: Option<u16>,
    headers: &RawContentHeaders,
    output: &'a mut dyn Write,
) -> Result<Destination<'a>> {
    let bodyless =
        status.is_some_and(|code| method == "HEAD" || matches!(code, 100..=199 | 204 | 304));
    let mut destination: Destination<'a> = Box::new(output);
    for field in &headers.content_encoding {
        let RawHeaderValue::Text(value) = field else {
            bail!("non-UTF-8 Content-Encoding");
        };
        for element in value.split(',') {
            let token = element.trim_matches([' ', '\t']);
            let coding = match token.to_ascii_lowercase().as_str() {
                "" | "identity" => continue,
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
    }
    if bodyless {
        return Ok(Box::new(Decoder::Bodyless));
    }
    Ok(destination)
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
    Bodyless,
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
            Self::Bodyless => {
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
            Self::Bodyless => Ok(()),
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
            Self::Bodyless => return Ok(()),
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
