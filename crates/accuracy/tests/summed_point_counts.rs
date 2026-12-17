//! T65 of the holes test plan: one Count-Min answers a sum of point counts
//! over any bound key set within the sum of the per-key bounds. A sum over at
//! most `m` keys errs by at most `m · e / width · N`, failing with
//! probability at most `m · e^{-depth}` (a union bound): the bound a key-set
//! hole's summed readout (rule R3) is sized with.

use asap_sketchlib::{CountMinSketch, DataInput, RegularPath, Vector2D};

/// A fixed-seed linear congruential generator, so the test is deterministic.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

const HOSTS: u64 = 300;
const USERS: u64 = 1000;
const ROWS: u64 = 100_000;
const WIDTH: usize = 1000;
const DEPTH: usize = 5;
const MAX_ROWS: usize = 3;

fn key(host: u64, user: u64) -> i64 {
    (host * USERS + user) as i64
}

/// T65. For 50 random bindings of at most 3 hosts and a random user, the
/// sum of the Count-Min's point counts of (host, user) over the bound hosts
/// is within `3 · e / 1000 · N` of the exact sum.
#[test]
fn count_min_point_counts_summed_over_a_binding_stay_within_the_scaled_bound() {
    let mut random = Lcg(17);
    let mut exact = vec![0u64; (HOSTS * USERS) as usize];
    let mut sketch = CountMinSketch::<Vector2D<i64>, RegularPath>::with_dimensions(DEPTH, WIDTH);
    for _ in 0..ROWS {
        // Skewed hosts: half the rows on the first 10 hosts.
        let host = match random.below(2) {
            0 => random.below(10),
            _ => random.below(HOSTS),
        };
        let user = random.below(USERS);
        exact[key(host, user) as usize] += 1;
        sketch.update(&DataInput::I64(key(host, user)));
    }
    let bound = MAX_ROWS as f64 * std::f64::consts::E / WIDTH as f64 * ROWS as f64;
    for _ in 0..50 {
        let size = 1 + random.below(MAX_ROWS as u64) as usize;
        let hosts: Vec<u64> = (0..size).map(|_| random.below(HOSTS)).collect();
        let user = random.below(USERS);
        let estimated: i64 = hosts
            .iter()
            .map(|&host| sketch.estimate(&DataInput::I64(key(host, user))))
            .sum();
        let true_sum: u64 = hosts
            .iter()
            .map(|&host| exact[key(host, user) as usize])
            .sum();
        let error = (estimated - true_sum as i64).unsigned_abs() as f64;
        assert!(
            error <= bound,
            "hosts {hosts:?}, user {user}: error {error} above {bound}"
        );
    }
}
