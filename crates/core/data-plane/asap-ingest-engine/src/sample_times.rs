//! A series' sample at a time it already has is the same sample sent again
//! (a sender's retry, or overlapping batches of a bulk load). Prometheus
//! keeps the first and drops the others; so does the data plane, on each
//! ingest shard, before the samples reach the raw data or push mode's open
//! windows. Runs read each series' samples in strictly increasing time (a
//! counter's state refuses a repeated time), and an additive view must not
//! count a sample twice. Rows with fields are told apart by them too
//! ([`RawSample::row_id`]): a table's series can have many rows at one time.

use std::collections::HashMap;
use std::sync::Arc;

use asap_storage_engine::{window_end, RawData, RawSample};

/// A pane: its metric's interned name and its end, in ms.
type PaneKey = (Arc<str>, i64);

/// The sample times one shard has kept, per metric and pane: for the panes
/// the watermark has not passed, and for older panes a late sample touched
/// since (read back from the raw data once). Owned by the shard, so the
/// raw data snapshots it shares do not copy it. A pane the raw data no
/// longer holds (or never held: push mode keeps no raw panes of the
/// metrics it pushes) cannot be read back, so a sample sent again after the
/// watermark passed its pane is kept.
#[derive(Default)]
pub(crate) struct SampleTimes {
    /// By metric name (the series' interned name, so a key costs no
    /// allocation) and pane end, the row id and time of each sample kept.
    by_pane: HashMap<PaneKey, ahash::HashSet<(u64, i64)>>,
}

impl SampleTimes {
    /// Of `samples` (accepted, of this shard's series), those at a time
    /// their series has no sample yet, in order; the others, and all but
    /// the first of repeats among `samples`, are dropped. `raw_data` holds
    /// what this shard kept, for panes not visited since the watermark
    /// passed them. Returns the kept samples and the row id and
    /// time of each dropped one.
    pub(crate) fn keep_new(
        &mut self,
        samples: Vec<RawSample>,
        raw_data: &RawData,
    ) -> (Vec<RawSample>, Vec<(u64, i64)>) {
        let width_ms = raw_data.pane_width_ms();
        let mut dropped = Vec::new();
        let mut last: Option<(usize, i64)> = None;
        let mut times: Option<&mut ahash::HashSet<(u64, i64)>> = None;
        let mut kept = Vec::with_capacity(samples.len());
        for sample in samples {
            let pane_end = window_end(sample.timestamp_ms, width_ms);
            // Samples of one metric and pane usually come together.
            let key = (sample.labels.metric_key(), pane_end);
            if last != Some(key) {
                let metric = &sample.labels.metric;
                times = Some(
                    self.by_pane
                        .entry((metric.clone(), pane_end))
                        .or_insert_with(|| {
                            raw_data
                                .sample_times(metric, pane_end)
                                .into_iter()
                                .collect()
                        }),
                );
                last = Some(key);
            }
            let times = times.as_mut().expect("set with `last`");
            let key = (sample.row_id(), sample.timestamp_ms);
            if times.insert(key) {
                kept.push(sample);
            } else {
                dropped.push(key);
            }
        }
        (kept, dropped)
    }

    /// Forgets the panes ending at or before `watermark_ms`: no sample is
    /// expected there any more (a late one reads its pane back from the
    /// raw data).
    pub(crate) fn forget_through(&mut self, watermark_ms: i64) {
        self.by_pane
            .retain(|(_, pane_end), _| *pane_end > watermark_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_storage_engine::intern_pairs;

    fn sample(instance: &str, timestamp_ms: i64, value: f64) -> RawSample {
        RawSample {
            labels: intern_pairs(&[("__name__", "m_sample_times"), ("instance", instance)]),
            timestamp_ms,
            value,
            fields: None,
        }
    }

    fn times(samples: &[RawSample]) -> Vec<(String, i64, f64)> {
        samples
            .iter()
            .map(|s| (s.labels["instance"].clone(), s.timestamp_ms, s.value))
            .collect()
    }

    /// A sample at a time its series has, in a later request at the pane's
    /// newest time or older, or with another value, or twice in one
    /// request, is dropped; another series' sample at that time is kept.
    #[test]
    fn a_repeated_series_and_time_is_dropped_first_kept() {
        let mut raw = RawData::for_metrics(&["m_sample_times".to_string()], 10_000);
        let mut seen = SampleTimes::default();
        let mut send = |samples: Vec<RawSample>, raw: &mut RawData| {
            let (kept, dropped) = seen.keep_new(samples, raw);
            raw.append(&kept);
            (times(&kept), dropped.len())
        };
        assert_eq!(
            send(
                vec![sample("a", 2_000, 1.0), sample("a", 8_000, 2.0)],
                &mut raw
            )
            .1,
            0
        );
        assert_eq!(
            send(
                vec![
                    sample("a", 8_000, 2.0),
                    sample("b", 8_000, 5.0),
                    sample("b", 8_000, 6.0)
                ],
                &mut raw
            ),
            (vec![("b".into(), 8_000, 5.0)], 2)
        );
        assert_eq!(send(vec![sample("a", 2_000, 7.0)], &mut raw), (vec![], 1));
        assert_eq!(raw.len(), 3);
    }

    /// Many requests at one time (200 of 1000 series each) cost one hash
    /// lookup per sample: a pane's times are read back from the raw data
    /// once, when the shard first sees the pane, not per request. Raw data
    /// here gains a sample behind the shard's back after the first request;
    /// a shard reading the pane per request would drop its resend.
    #[test]
    fn a_pane_is_read_back_once_however_many_requests_share_a_time() {
        let mut raw = RawData::for_metrics(&["m_sample_times".to_string()], 10_000);
        let mut seen = SampleTimes::default();
        let request = || -> Vec<RawSample> {
            (0..1_000)
                .map(|i| sample(&format!("s{i}"), 5_000, 1.0))
                .collect()
        };
        let (kept, _) = seen.keep_new(request(), &raw);
        raw.append(&kept);
        raw.append(&[sample("unseen", 5_000, 1.0)]);
        let mut dropped = 0;
        for _ in 1..200 {
            let (kept, repeated) = seen.keep_new(request(), &raw);
            assert!(kept.is_empty());
            dropped += repeated.len();
        }
        assert_eq!(dropped, 199 * 1_000);
        let (kept, _) = seen.keep_new(vec![sample("unseen", 5_000, 1.0)], &raw);
        assert_eq!(kept.len(), 1, "the pane was read back again");
        let times_held: usize = seen.by_pane.values().map(|times| times.len()).sum();
        assert_eq!(times_held, 1_001);
    }

    /// Once the watermark passed a pane, its times are forgotten; a late
    /// sample there is checked against the raw data, read back once.
    #[test]
    fn a_sealed_pane_is_read_back_from_the_raw_data() {
        let mut raw = RawData::for_metrics(&["m_sample_times".to_string()], 10_000);
        let mut seen = SampleTimes::default();
        let (kept, _) = seen.keep_new(
            vec![sample("a", 2_000, 1.0), sample("a", 12_000, 1.0)],
            &raw,
        );
        raw.append(&kept);
        raw.seal_through(10_000);
        seen.forget_through(10_000);
        assert_eq!(seen.by_pane.len(), 1);
        let (kept, dropped) =
            seen.keep_new(vec![sample("a", 2_000, 9.0), sample("a", 3_000, 1.0)], &raw);
        assert_eq!(
            (times(&kept), dropped),
            (
                vec![("a".into(), 3_000, 1.0)],
                vec![(kept[0].row_id(), 2_000)]
            )
        );
    }

    /// Rows of one series and time that differ in a field are all kept; one
    /// sent again is dropped, also once its pane is read back from the raw
    /// data. The same field on another series is another row.
    #[test]
    fn rows_of_a_series_and_time_are_told_apart_by_their_fields() {
        let row = |instance: &str, fields: &[(&str, &str)]| RawSample {
            fields: asap_storage_engine::RowFields::new(fields),
            ..sample(instance, 2_000, 1.0)
        };
        let rows = vec![
            row("a", &[("user", "u1")]),
            row("a", &[("user", "u2")]),
            row("a", &[]),
            row("b", &[("user", "u1")]),
        ];
        let mut raw = RawData::for_metrics(&["m_sample_times".to_string()], 10_000);
        let mut seen = SampleTimes::default();
        let (kept, dropped) = seen.keep_new(rows.clone(), &raw);
        assert_eq!((&kept, dropped.len()), (&rows, 0));
        raw.append(&kept);
        assert_eq!(seen.keep_new(rows.clone(), &raw).1.len(), 4);
        seen.forget_through(10_000);
        let mut again = rows;
        again.push(row("b", &[("user", "u2")]));
        let (kept, dropped) = seen.keep_new(again.clone(), &raw);
        assert_eq!((kept, dropped.len()), (again.split_off(4), 4));
    }
}
