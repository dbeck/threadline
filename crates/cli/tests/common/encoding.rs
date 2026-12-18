use std::io::{Read, Write};

pub fn encode(coding: &str, data: &[u8]) -> Vec<u8> {
    use flate2::read::{GzEncoder, ZlibEncoder};

    let mut bytes = Vec::new();
    match coding {
        "identity" => bytes.extend(data),
        "gzip" | "x-gzip" => {
            GzEncoder::new(data, Default::default())
                .read_to_end(&mut bytes)
                .unwrap();
        }
        "deflate" => {
            ZlibEncoder::new(data, Default::default())
                .read_to_end(&mut bytes)
                .unwrap();
        }
        "br" => {
            brotli::CompressorWriter::new(&mut bytes, 4096, 4, 20)
                .write_all(data)
                .unwrap();
        }
        "zstd" => bytes = zstd::encode_all(data, 1).unwrap(),
        _ => panic!("unknown coding {coding}"),
    }
    bytes
}
