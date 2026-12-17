//! Length-delimited protobuf кодек протокола `/rouse/bundle/1`.

use std::io;

use libp2p::futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use libp2p::request_response::Codec;

/// Максимальный размер сериализованного запроса чанка.
pub(crate) const MAX_REQUEST_FRAME_BYTES: usize = 128;
/// Запас на protobuf-обёртку ответа сверх `chunk_bytes` и 32-байтного BLAKE3.
const RESPONSE_OVERHEAD_BYTES: usize = 256;

/// Кодек запросов и ответов чанков canonical-бандлов.
#[derive(Clone)]
pub(crate) struct ChunkCodec {
    max_response_frame_bytes: usize,
}

impl ChunkCodec {
    pub(crate) fn new(max_chunk_bytes: u32) -> Self {
        Self {
            max_response_frame_bytes: max_chunk_bytes as usize + RESPONSE_OVERHEAD_BYTES,
        }
    }
}

async fn read_frame(io: &mut (impl AsyncRead + Unpin), max_len: usize) -> io::Result<Vec<u8>> {
    let mut prefix = [0u8; 4];
    io.read_exact(&mut prefix).await?;
    let len = u32::from_le_bytes(prefix) as usize;
    if len == 0 || len > max_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("размер P2P кадра {len} вне диапазона 1..={max_len}"),
        ));
    }
    let mut buf = vec![0u8; len];
    io.read_exact(&mut buf).await?;
    Ok(buf)
}

async fn write_frame(
    io: &mut (impl AsyncWrite + Unpin),
    bytes: &[u8],
    max_len: usize,
) -> io::Result<()> {
    if bytes.is_empty() || bytes.len() > max_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "размер P2P кадра {} вне диапазона 1..={max_len}",
                bytes.len()
            ),
        ));
    }
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "кадр слишком велик"))?;
    io.write_all(&len.to_le_bytes()).await?;
    io.write_all(bytes).await?;
    io.flush().await
}

impl Codec for ChunkCodec {
    type Protocol = &'static str;
    type Request = rouse_proto::p2p::ChunkRequest;
    type Response = rouse_proto::p2p::ChunkResponse;

    async fn read_request<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        let buf = read_frame(io, MAX_REQUEST_FRAME_BYTES).await?;
        rouse_proto::p2p::ChunkRequest::decode(&buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
    }

    async fn read_response<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        let buf = read_frame(io, self.max_response_frame_bytes).await?;
        rouse_proto::p2p::ChunkResponse::decode(&buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
    }

    async fn write_request<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
        req: Self::Request,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        write_frame(io, &req.encode(), MAX_REQUEST_FRAME_BYTES).await
    }

    async fn write_response<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
        res: Self::Response,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        write_frame(io, &res.encode(), self.max_response_frame_bytes).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rouse_core::BundleHash;

    #[tokio::test]
    async fn frame_rejects_oversized_length_prefix() {
        let mut buf = Vec::new();
        let huge = (u32::MAX).to_le_bytes();
        buf.extend_from_slice(&huge);
        let mut cursor = futures_util::io::Cursor::new(buf);
        let err = read_frame(&mut cursor, MAX_REQUEST_FRAME_BYTES)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn codec_roundtrips_chunk_response() {
        let mut codec = ChunkCodec::new(4096);
        let resp =
            rouse_proto::p2p::ChunkResponse::new(0, Bytes::from(vec![7u8; 4096]), 8192, false);
        let mut buf = Vec::new();
        {
            let mut writer = futures_util::io::Cursor::new(&mut buf);
            codec
                .write_response(&"/rouse/bundle/1", &mut writer, resp.clone())
                .await
                .unwrap();
        }
        let mut reader = futures_util::io::Cursor::new(buf);
        let decoded = codec
            .read_response(&"/rouse/bundle/1", &mut reader)
            .await
            .unwrap();
        assert_eq!(decoded, resp);
        assert_eq!(decoded.chunk_blake3, BundleHash::compute(&vec![7u8; 4096]));
    }
}
