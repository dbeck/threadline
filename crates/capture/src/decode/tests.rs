use super::*;

#[path = "../../../../tests/encoding.rs"]
mod encoding;
use encoding::encode;

fn headers(fields: &[&str]) -> RawContentHeaders {
    RawContentHeaders {
        content_type: None,
        content_encoding: fields
            .iter()
            .map(|s| RawHeaderValue::Text(s.to_string()))
            .collect(),
        content_length: Some(1),
    }
}

fn live_headers(fields: &[&str]) -> ContentHeaders {
    ContentHeaders {
        content_type: None,
        content_encoding: fields.iter().map(|s| s.parse().unwrap()).collect(),
        content_length: None,
    }
}

#[test]
fn normalized_codings_preserve_application_order_and_repetition() -> Result<()> {
    let fields = [" GZiP, identity ", "br, ", " ,GZIP", ""];
    let live = live_headers(&fields);
    let encoding = ContentEncoding::from_headers(&live)?;
    assert_eq!(
        encoding.normalized().as_deref(),
        Some("gzip, identity, br, gzip")
    );
    assert_eq!(
        encoding.normalized(),
        ContentEncoding::from_raw(&headers(&fields))?.normalized()
    );
    assert_eq!(live.content_encoding, fields);
    for fields in [&[][..], &[" , ", ""]] {
        assert_eq!(
            ContentEncoding::from_headers(&live_headers(fields))?.normalized(),
            None
        );
    }
    Ok(())
}

#[test]
fn unsupported_and_non_utf8_encodings_fail_before_decoding() -> Result<()> {
    let mut invalid = live_headers(&[]);
    invalid
        .content_encoding
        .push(b"\xff".as_slice().try_into()?);
    assert!(ContentEncoding::from_headers(&invalid).is_err());
    let unknown = ContentEncoding::from_headers(&live_headers(&["gzip, Unknown"]))?;
    assert_eq!(unknown.normalized().as_deref(), Some("gzip, unknown"));
    let mut sink = io::sink();
    assert!(
        unknown
            .decoder("POST", None, Box::new(&mut sink as &mut dyn Write))
            .is_err()
    );

    Ok(())
}

#[test]
fn finalization_checks_truncated_streams_and_nested_checksums() -> Result<()> {
    let mut sink = io::sink();
    for name in ["gzip", "deflate", "br", "zstd"] {
        let mut encoded = encode(name, b"data: [DONE]\n\n");
        encoded.pop();
        let encoding = ContentEncoding::from_headers(&live_headers(&[name]))?;
        let mut decoder =
            encoding.decoder("POST", Some(200), Box::new(&mut sink as &mut dyn Write))?;
        decoder.write_all(&encoded)?;
        assert!(decoder.finish().is_err(), "{name}");
    }
    let mut gzip = encode("gzip", b"data: [DONE]\n\n");
    let crc = gzip.len() - 8;
    gzip[crc] ^= 1;
    let encoding = ContentEncoding::from_headers(&live_headers(&["gzip", "br"]))?;
    let mut decoder = encoding.decoder("POST", Some(200), Box::new(&mut sink as &mut dyn Write))?;
    assert!(
        decoder
            .write_all(&encode("br", &gzip))
            .and_then(|_| decoder.finish())
            .is_err()
    );
    Ok(())
}

fn check_chunks(fields: &[&str], encoded: &[u8], expected: &[u8]) -> Result<()> {
    for sizes in [&[1][..], &[3, 7, 2, 15], &[encoded.len()]] {
        let mut output = Vec::new();
        let mut live_output = Vec::new();
        let mut decoder = writer("POST", None, &headers(fields), &mut output)?;
        let encoding = ContentEncoding::from_headers(&live_headers(fields))?;
        let mut live = encoding.decoder(
            "POST",
            Some(200),
            Box::new(&mut live_output as &mut dyn Write),
        )?;
        let mut remaining = encoded;
        for size in sizes.iter().cycle() {
            if remaining.is_empty() {
                break;
            }
            let (chunk, rest) = remaining.split_at((*size).min(remaining.len()));
            decoder.write_all(chunk)?;
            live.write_all(chunk)?;
            remaining = rest;
        }
        decoder.finish()?;
        live.finish()?;
        assert_eq!(live_output, output);
        assert_eq!(output, expected, "{fields:?} {sizes:?}");
    }
    Ok(())
}

#[test]
fn decodes_across_chunk_boundaries() -> Result<()> {
    let data = b"\0\xffbinary\n\x80".repeat(800);
    for name in ["identity", "gzip", "x-gzip", "deflate", "br", "zstd"] {
        check_chunks(&[name], &encode(name, &data), &data)?;
    }
    let mut members = encode("gzip", &data[..13]);
    members.extend(encode("gzip", &data[13..]));
    check_chunks(&["gzip"], &members, &data)?;
    let stacked = encode("br", &members);
    check_chunks(&[" GZiP, \tidentity ", "", ", Br "], &stacked, &data)?;
    check_chunks(&["gzip, br"], &stacked, &data)?;
    check_chunks(&["", " ,\t,"], &data, &data)?;
    check_chunks(&[], &data, &data)
}

#[test]
fn only_bodyless_responses_skip_frame_validation() -> Result<()> {
    for (method, status) in [("HEAD", 200), ("GET", 103), ("POST", 204), ("GET", 304)] {
        let mut sink = io::sink();
        writer(method, Some(status), &headers(&["gzip"]), &mut sink)?.finish()?;
        assert!(writer(method, Some(status), &headers(&["unknown"]), &mut sink).is_err());
        assert!(
            writer(method, Some(status), &headers(&[]), &mut sink)?
                .write_all(b"x")
                .is_err()
        );
    }
    for status in [None, Some(200)] {
        let method = if status.is_none() { "HEAD" } else { "GET" };
        for name in ["gzip", "deflate", "br", "zstd"] {
            let mut sink = io::sink();
            assert!(
                writer(method, status, &headers(&[name]), &mut sink)?
                    .finish()
                    .is_err(),
                "{name}"
            );
        }
    }
    Ok(())
}

#[test]
fn propagates_output_failure_after_a_decoded_prefix() -> Result<()> {
    let encoded = encode("br", &encode("gzip", b"abcdef"));
    let mut prefix = [0; 3];
    let mut destination = &mut prefix[..];
    let mut decoder = writer("GET", Some(200), &headers(&["gzip, br"]), &mut destination)?;
    let error = decoder
        .write_all(&encoded)
        .and_then(|_| decoder.finish())
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    assert_eq!(&prefix, b"abc");
    Ok(())
}

#[test]
fn rejects_raw_deflate_and_trailing_bytes() -> Result<()> {
    let mut encoder = flate2::write::DeflateEncoder::new(Vec::new(), Default::default());
    encoder.write_all(b"not zlib wrapped")?;
    let mut cases = vec![("deflate", encoder.finish()?)];
    for coding in ["gzip", "deflate", "br", "zstd"] {
        let mut bytes = encode(coding, b"complete");
        bytes.extend_from_slice(b"trailing garbage");
        cases.push((coding, bytes));
    }
    for (coding, bytes) in cases {
        let mut sink = io::sink();
        let mut decoder = writer("GET", Some(200), &headers(&[coding]), &mut sink)?;
        assert!(
            decoder
                .write_all(&bytes)
                .and_then(|_| decoder.finish())
                .is_err(),
            "{coding}"
        );
    }
    Ok(())
}

#[test]
fn streams_large_stacked_output_before_finish() -> Result<()> {
    let frame = encode("zstd", &encode("gzip", &[7; 1024]));
    let mut destination = [0u8; 1024];
    let mut prefix = &mut destination[..];
    let encoding = ContentEncoding::from_headers(&live_headers(&["gzip, zstd"]))?;
    let mut decoder =
        encoding.decoder("GET", Some(200), Box::new(&mut prefix as &mut dyn Write))?;
    let error = (0..1024)
        .try_for_each(|_| decoder.write_all(&frame))
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    drop(decoder);
    assert_eq!(destination, [7; 1024]);
    Ok(())
}
