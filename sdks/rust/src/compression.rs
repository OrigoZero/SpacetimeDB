use crate::websocket::WsError;
use spacetimedb_client_api_messages::websocket as ws;
use std::borrow::Cow;
use std::io::{self, Read as _};
use std::sync::Arc;

fn brotli_decompress(bytes: &[u8]) -> Result<Vec<u8>, io::Error> {
    let mut decompressed = Vec::new();
    brotli_decompressor::BrotliDecompress(&mut &bytes[..], &mut decompressed)?;
    Ok(decompressed)
}

fn gzip_decompress(bytes: &[u8]) -> Result<Vec<u8>, io::Error> {
    let mut decompressed = Vec::new();
    let _ = flate2::read::GzDecoder::new(bytes).read_to_end(&mut decompressed)?;
    Ok(decompressed)
}

/// Decompresses a `ServerMessage` encoded in BSATN into the raw BSATN
/// for further deserialization.
pub(crate) fn decompress_server_message(raw: &[u8]) -> Result<Cow<'_, [u8]>, WsError> {
    let err_decompress = |scheme| {
        move |source| WsError::Decompress {
            scheme,
            source: Arc::new(source),
        }
    };
    match raw {
        [] => Err(WsError::EmptyMessage),
        [ws::common::SERVER_MSG_COMPRESSION_TAG_NONE, bytes @ ..] => Ok(Cow::Borrowed(bytes)),
        [ws::common::SERVER_MSG_COMPRESSION_TAG_BROTLI, bytes @ ..] => brotli_decompress(bytes)
            .map(Cow::Owned)
            .map_err(err_decompress("brotli")),
        [ws::common::SERVER_MSG_COMPRESSION_TAG_GZIP, bytes @ ..] => {
            gzip_decompress(bytes).map(Cow::Owned).map_err(err_decompress("gzip"))
        }
        [c, ..] => Err(WsError::UnknownCompressionScheme { scheme: *c }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &[u8] = b"one row, one row, one row, one row, one row";
    const BROTLI: &[u8] = &[
        27, 42, 0, 248, 141, 211, 13, 119, 243, 115, 18, 85, 130, 188, 221, 53, 75, 153, 155, 156, 232, 39, 24, 200,
        210, 13,
    ];
    const GZIP: &[u8] = &[
        31, 139, 8, 0, 0, 0, 0, 0, 0, 3, 203, 207, 75, 85, 40, 202, 47, 215, 81, 200, 39, 200, 0, 0, 171, 235, 206, 95,
        43, 0, 0, 0,
    ];

    fn message(tag: u8, bytes: &[u8]) -> Vec<u8> {
        [&[tag], bytes].concat()
    }

    #[test]
    fn a_message_is_read_in_each_compression_a_server_sends() {
        for (tag, bytes) in [
            (ws::common::SERVER_MSG_COMPRESSION_TAG_NONE, TEXT),
            (ws::common::SERVER_MSG_COMPRESSION_TAG_BROTLI, BROTLI),
            (ws::common::SERVER_MSG_COMPRESSION_TAG_GZIP, GZIP),
        ] {
            assert_eq!(&*decompress_server_message(&message(tag, bytes)).unwrap(), TEXT, "tag {tag}");
        }
    }

    #[test]
    fn a_compressed_message_cut_short_is_an_error_naming_its_scheme() {
        for (tag, bytes, name) in [
            (ws::common::SERVER_MSG_COMPRESSION_TAG_BROTLI, BROTLI, "brotli"),
            (ws::common::SERVER_MSG_COMPRESSION_TAG_GZIP, GZIP, "gzip"),
        ] {
            let cut = message(tag, &bytes[..bytes.len() / 2]);
            assert!(
                matches!(decompress_server_message(&cut), Err(WsError::Decompress { scheme, .. }) if scheme == name),
                "{name}"
            );
        }
    }
}
