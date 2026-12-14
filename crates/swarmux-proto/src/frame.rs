//! Length-prefixed `postcard` frames: a little-endian `u32` body length, then the body.

use serde::{de::DeserializeOwned, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Largest accepted frame body. Bounds what a peer can make us allocate.
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

const HEADER_LEN: usize = 4;

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("frame of {0} bytes exceeds the {MAX_FRAME_LEN} byte limit")]
    TooLarge(usize),
    #[error("stream ended in the middle of a frame")]
    Truncated,
    #[error("codec: {0}")]
    Codec(#[from] postcard::Error),
}

/// Encode `msg` as one frame, header included.
pub fn encode<T: Serialize>(msg: &T) -> Result<Vec<u8>, FrameError> {
    let mut buf = postcard::to_extend(msg, vec![0u8; HEADER_LEN])?;
    let len = buf.len() - HEADER_LEN;
    if len > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge(len));
    }
    buf[..HEADER_LEN].copy_from_slice(&(len as u32).to_le_bytes());
    Ok(buf)
}

/// Write one frame. The frame goes out in a single `write_all`.
pub async fn write_frame<W, T>(w: &mut W, msg: &T) -> Result<(), FrameError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    w.write_all(&encode(msg)?).await?;
    Ok(())
}

/// Read one frame. Returns `Ok(None)` if the stream ended cleanly on a frame boundary.
///
/// Not cancel-safe: dropping the future mid-frame loses the bytes already read.
pub async fn read_frame<R, T>(r: &mut R) -> Result<Option<T>, FrameError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut header = [0u8; HEADER_LEN];
    let mut filled = 0;
    while filled < HEADER_LEN {
        match r.read(&mut header[filled..]).await? {
            0 if filled == 0 => return Ok(None),
            0 => return Err(FrameError::Truncated),
            n => filled += n,
        }
    }
    let len = u32::from_le_bytes(header) as usize;
    if len > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge(len));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await.map_err(|e| match e.kind() {
        std::io::ErrorKind::UnexpectedEof => FrameError::Truncated,
        _ => FrameError::Io(e),
    })?;
    Ok(Some(postcard::from_bytes(&body)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::msg::{ClientMsg, NodeMsg, Seq, SessionId};

    #[tokio::test]
    async fn frames_round_trip_in_order() {
        let (mut a, mut b) = tokio::io::duplex(64);
        let sent = vec![
            NodeMsg::Pong { nonce: 7 },
            NodeMsg::Output {
                session: SessionId(u128::MAX),
                seq: Seq(42),
                data: vec![0xAB; 5000],
            },
            NodeMsg::Heartbeat {
                uptime_ms: 1,
                live_sessions: 0,
            },
        ];
        let to_send = sent.clone();
        let writer = tokio::spawn(async move {
            for m in &to_send {
                write_frame(&mut a, m).await.unwrap();
            }
        });
        let mut got = Vec::new();
        while let Some(m) = read_frame::<_, NodeMsg>(&mut b).await.unwrap() {
            got.push(m);
        }
        writer.await.unwrap();
        assert_eq!(got, sent);
    }

    #[tokio::test]
    async fn clean_eof_is_none_and_mid_frame_eof_is_truncated() {
        let mut empty: &[u8] = &[];
        assert!(read_frame::<_, ClientMsg>(&mut empty).await.unwrap().is_none());

        let full = encode(&ClientMsg::Ping { nonce: 1 }).unwrap();
        for cut in 1..full.len() {
            let mut partial = &full[..cut];
            let err = read_frame::<_, ClientMsg>(&mut partial).await.unwrap_err();
            assert!(matches!(err, FrameError::Truncated), "cut at {cut}: {err}");
        }
    }

    #[tokio::test]
    async fn oversized_length_is_rejected_before_allocating() {
        let mut bytes: &[u8] = &u32::MAX.to_le_bytes();
        let err = read_frame::<_, ClientMsg>(&mut bytes).await.unwrap_err();
        assert!(matches!(err, FrameError::TooLarge(_)));
    }

    #[tokio::test]
    async fn garbage_body_is_a_codec_error() {
        let mut bytes = 3u32.to_le_bytes().to_vec();
        bytes.extend_from_slice(&[0xFF, 0xFF, 0xFF]);
        let err = read_frame::<_, ClientMsg>(&mut bytes.as_slice()).await.unwrap_err();
        assert!(matches!(err, FrameError::Codec(_)));
    }
}
