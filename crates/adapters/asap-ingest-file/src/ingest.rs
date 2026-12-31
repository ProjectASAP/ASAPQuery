//! A file ingested into the installed ingest engine (the `file` data source), the
//! file adapter's counterpart of an ingest route.

use std::time::Duration;

use asap_ingest_engine::{IngestError, InstalledPrecompute, InterningSampleBuilder};
use asap_self_instrumentation::LogLimiter;

use crate::{read_file, FileIngestError, FileRead, FileSource};

/// Ingests a CSV or JSON-lines file (`read_file`, each row's series
/// interned) into `ingest` through the path Remote Write requests take, one
/// batch of rows at a time, a batch retried while the engine is busy where
/// a request would get 503. A row breaking its
/// metric's declared sign is skipped, counted and logged, as Remote Write
/// refuses such a sample. With `advance_watermark`, then raises the
/// event-time barrier to the file's newest sample (as
/// `/api/v1/precompute/watermark` does), so every window ending by then is
/// refreshed without waiting for the wall clock; only for a data plane the
/// file is the only producer of, since the barrier makes any other
/// producer's samples at or before it late. Without, windows close as they
/// do for Remote Write. ASAPQuery's file sources instead stop its
/// precompute engine at the end of the file, closing every window. `Err`
/// when the file is not read to its end (the batches before it stay
/// ingested) or the engine has stopped.
pub async fn ingest_file(
    ingest: InstalledPrecompute,
    source: FileSource,
    advance_watermark: bool,
) -> Result<FileRead, FileIngestError> {
    let reader = ingest.clone();
    let read = tokio::task::spawn_blocking(move || {
        let mut refusal_log_limiter = LogLimiter::default();
        read_file(&source, &mut InterningSampleBuilder, |batch| {
            // `try_ingest` takes the batch and drops it when busy, so each
            // try hands it a copy (`RawSample`: an interned series pointer,
            // a time and a value). Nothing is queued or counted on `Busy`.
            loop {
                match reader.try_ingest(batch.clone()) {
                    Ok(refused) => {
                        if let Some(refused) = &refused {
                            if let Some(suppressed) = refusal_log_limiter.suppressed_if_due() {
                                tracing::warn!(path = %source.path.display(), suppressed, "{refused}");
                            }
                        }
                        return Ok(());
                    }
                    Err(IngestError::Busy) => std::thread::sleep(Duration::from_millis(10)),
                    Err(error) => return Err(error.to_string()),
                }
            }
        })
    })
    .await
    .map_err(|error| FileIngestError(error.to_string()))??;
    if let (true, Some(newest_timestamp_ms)) = (advance_watermark, read.newest_timestamp_ms) {
        ingest
            .advance_watermark(newest_timestamp_ms)
            .await
            .map_err(|error| FileIngestError(error.to_string()))?;
    }
    Ok(read)
}
