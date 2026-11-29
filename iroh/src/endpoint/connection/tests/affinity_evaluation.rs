//! Characterize affinity when the direct path closes but relay remains usable.

use std::time::{Duration, Instant};

use noq::StreamAffinity;

use super::*;
use crate::endpoint::{PathId, ReadError, ReadToEndError};

const PAYLOAD_BYTES: usize = 64 * 1024;
const RESET_CODE: u32 = 99;

#[derive(Clone, Copy, Debug)]
enum Mode {
    Automatic,
    StickyDirect,
}

impl Mode {
    async fn run(self) -> Result {
        let (relay, server, client, conn, accepted) =
            tokio::time::timeout(Duration::from_secs(10), connect_with_relay())
                .await
                .anyerr()??;
        let mut paths = conn.paths_stream();
        let relay_id = tokio::time::timeout(
            Duration::from_secs(5),
            paths.wait_any(|path| path.is_relay()),
        )
        .await
        .anyerr()?
        .expect("relay path opened")
        .id();
        let direct_id = tokio::time::timeout(
            Duration::from_secs(5),
            paths.wait_any(|path| path.is_ip() && path.is_selected()),
        )
        .await
        .anyerr()?
        .expect("direct path selected")
        .id();
        let receiver = tokio::spawn(async move {
            let (mut send, mut recv) = accepted.accept_bi().await.unwrap();
            let mut start = [0; 1];
            recv.read_exact(&mut start).await.unwrap();
            send.write_all(&start).await.unwrap();
            // bounded: this experiment sends exactly one 64 KiB payload.
            let result = recv.read_to_end(PAYLOAD_BYTES).await;
            match self {
                Mode::Automatic => {
                    let data = result.expect("automatic stream arrives over relay");
                    assert_eq!(data.len(), PAYLOAD_BYTES);
                    assert!(data.iter().all(|byte| *byte == 0xa5));
                    send.write_all(&(data.len() as u64).to_le_bytes())
                        .await
                        .unwrap();
                    send.finish().unwrap();
                    send.stopped().await.unwrap();
                }
                Mode::StickyDirect => {
                    assert!(matches!(
                        result,
                        Err(ReadToEndError::Read(ReadError::Reset(code)))
                            if code == RESET_CODE.into()
                    ));
                }
            }
        });
        let (mut send, mut recv) = conn.open_bi().await.anyerr()?;
        if matches!(self, Mode::StickyDirect) {
            send.set_affinity(StreamAffinity::Sticky(direct_id))
                .anyerr()?;
        }
        send.write_all(&[7]).await.anyerr()?;
        let mut started = [0; 1];
        tokio::time::timeout(Duration::from_secs(2), recv.read_exact(&mut started))
            .await
            .anyerr()?
            .anyerr()?;
        conn.inner
            .path(direct_id)
            .expect("direct path exists")
            .close()
            .anyerr()?;
        tokio::time::timeout(Duration::from_secs(2), paths.wait_closed(direct_id))
            .await
            .anyerr()?
            .expect("closed direct path observed");
        let before = Self::relay_stats(&conn, relay_id);
        // bounded: one fixed 64 KiB payload, independent of workspace data.
        let data = vec![0xa5; PAYLOAD_BYTES];
        let start = Instant::now();
        send.write_all(&data).await.anyerr()?;
        let mut ack = [0; 8];
        match self {
            Mode::Automatic => {
                send.finish().anyerr()?;
                tokio::time::timeout(Duration::from_secs(3), recv.read_exact(&mut ack))
                    .await
                    .anyerr()?
                    .anyerr()?;
                assert_eq!(u64::from_le_bytes(ack), PAYLOAD_BYTES as u64);
                let after = Self::relay_stats(&conn, relay_id);
                assert!(after.frame_tx.stream > before.frame_tx.stream);
                println!(
                    "AFFINITY_LOSS mode=automatic elapsed_us={} relay_bytes={} relay_stream_frames={}",
                    start.elapsed().as_micros(),
                    after.udp_tx.bytes - before.udp_tx.bytes,
                    after.frame_tx.stream - before.frame_tx.stream,
                );
            }
            Mode::StickyDirect => {
                assert!(
                    tokio::time::timeout(Duration::from_millis(300), recv.read_exact(&mut ack))
                        .await
                        .is_err(),
                    "sticky stream must not silently migrate to relay"
                );
                let after = Self::relay_stats(&conn, relay_id);
                assert_eq!(after.frame_tx.stream, before.frame_tx.stream);
                println!(
                    "AFFINITY_LOSS mode=sticky_direct elapsed_us={} relay_bytes={} relay_stream_frames=0 outcome=caller_reset",
                    start.elapsed().as_micros(),
                    after.udp_tx.bytes - before.udp_tx.bytes,
                );
                send.reset(RESET_CODE.into()).anyerr()?;
            }
        }
        tokio::time::timeout(Duration::from_secs(3), receiver)
            .await
            .anyerr()?
            .anyerr()?;
        conn.close(0u32.into(), b"experiment complete");
        client.close().await;
        server.close().await;
        relay.shutdown().await.anyerr()?;
        Ok(())
    }

    fn relay_stats(conn: &Connection, id: PathId) -> crate::endpoint::PathStats {
        conn.paths()
            .get(id)
            .expect("relay path remains open")
            .stats()
    }
}

#[tokio::test]
async fn automatic_affinity_can_recover_over_relay_after_direct_path_closes() -> Result {
    Mode::Automatic.run().await
}

#[tokio::test]
async fn sticky_direct_affinity_requires_caller_action_after_path_closes() -> Result {
    Mode::StickyDirect.run().await
}
