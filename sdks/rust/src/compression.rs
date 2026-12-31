use crate::websocket::WsError;
use bytes::Bytes;
use spacetimedb_client_api_messages::websocket as ws;
use std::io;
use std::sync::Arc;

/// Takes a message as it is unpacked.
///
/// Its length is known at its end alone. A vector that outgrows its room is
/// copied into one twice as long, so a long message would stand in memory twice
/// as it grows and take up to twice its length from then on: it is taken in
/// pieces, and put together once.
#[derive(Default)]
struct Unpacking {
    full: Vec<Vec<u8>>,
    last: Vec<u8>,
}

/// The longest a piece of a message being unpacked grows.
const PIECE: usize = 1 << 20;

impl io::Write for Unpacking {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if !self.last.is_empty() && self.last.len() + bytes.len() > PIECE {
            self.full.push(std::mem::replace(&mut self.last, Vec::with_capacity(PIECE)));
        }
        self.last.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Unpacking {
    fn finish(self) -> Bytes {
        if self.full.is_empty() {
            return self.last.into();
        }
        let len = self.full.iter().map(Vec::len).sum::<usize>() + self.last.len();
        let mut whole = Vec::with_capacity(len);
        for piece in self.full.into_iter().chain([self.last]) {
            whole.extend_from_slice(&piece);
        }
        whole.into()
    }
}

fn brotli_decompress(mut bytes: &[u8]) -> Result<Bytes, io::Error> {
    let mut unpacking = Unpacking::default();
    brotli_decompressor::BrotliDecompress(&mut bytes, &mut unpacking)?;
    Ok(unpacking.finish())
}

fn gzip_decompress(bytes: &[u8]) -> Result<Bytes, io::Error> {
    let mut unpacking = Unpacking::default();
    io::copy(&mut flate2::read::GzDecoder::new(bytes), &mut unpacking)?;
    Ok(unpacking.finish())
}

/// The BSATN of a server message.
#[derive(Debug)]
pub(crate) enum Unpacked<'a> {
    /// As the server sent it, uncompressed.
    AsSent(&'a [u8]),
    /// Out of a compressed message.
    Out(Bytes),
}

impl std::ops::Deref for Unpacked<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::AsSent(bytes) => bytes,
            Self::Out(bytes) => bytes,
        }
    }
}

/// Decompresses a `ServerMessage` encoded in BSATN into the raw BSATN
/// for further deserialization.
pub(crate) fn decompress_server_message(raw: &[u8]) -> Result<Unpacked<'_>, WsError> {
    let err_decompress = |scheme| {
        move |source| WsError::Decompress {
            scheme,
            source: Arc::new(source),
        }
    };
    match raw {
        [] => Err(WsError::EmptyMessage),
        [ws::common::SERVER_MSG_COMPRESSION_TAG_NONE, bytes @ ..] => Ok(Unpacked::AsSent(bytes)),
        [ws::common::SERVER_MSG_COMPRESSION_TAG_BROTLI, bytes @ ..] => {
            brotli_decompress(bytes).map(Unpacked::Out).map_err(err_decompress("brotli"))
        }
        [ws::common::SERVER_MSG_COMPRESSION_TAG_GZIP, bytes @ ..] => {
            gzip_decompress(bytes).map(Unpacked::Out).map_err(err_decompress("gzip"))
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

    /// A message of any length is put together whole, in room for it alone.
    #[test]
    fn a_long_message_is_unpacked_in_pieces_and_put_together_once() {
        use std::io::Write as _;
        for len in [0usize, 1, 5_000, PIECE - 1, PIECE, PIECE + 1, 3 * PIECE + 77] {
            let message: Vec<u8> = (0..len).map(|i| (i % 253) as u8 ^ (i >> 8) as u8).collect();
            for step in [977usize, 4096, 2 * PIECE] {
                let mut unpacking = Unpacking::default();
                for part in message.chunks(step) {
                    unpacking.write_all(part).unwrap();
                }
                assert!(unpacking.full.iter().all(|piece| piece.len() <= PIECE.max(step)), "{len} in steps of {step}");
                let whole = unpacking.finish();
                assert_eq!(whole, message, "{len} in steps of {step}");
                if len > 2 * PIECE && step < PIECE {
                    let room = whole.try_into_mut().expect("nobody else holds it").capacity();
                    assert_eq!(room, len, "{len} in steps of {step}");
                }
            }
        }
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
