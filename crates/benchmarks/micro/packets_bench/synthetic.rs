//! The network evaluation's synthetic packet stream at scale x1: 20,000
//! packets per second, seeded, so the rows of event second `s` are a pure
//! function of `s` and every run feeds the same rows.
//!
//! Source addresses come from 500 /16 prefixes (Zipf 1.1); each /16 holds
//! 256 /24s (Zipf 1.3), each /24 256 hosts (Zipf 1.3). Destinations are
//! 20,000 hosts (Zipf 1.2); destination ports are a popular-port list,
//! then ports from 1024 (Zipf 1.3 over 2,000 ranks). The protocol follows
//! the port (UDP for 53 and 123, 2% ICMP, else TCP), and sizes are bimodal
//! (45% 40-80 B, 35% 1400-1500 B, the rest log-uniform in between). Two
//! anomaly episodes repeat: a port scan (2 hosts of one /24, 3% of the
//! rows, 60 s every 300 s) and a DDoS (200 hosts in each of 20 /24s, 10% of
//! the rows, one victim on port 80, 120 s every 600 s). Over 5 minutes this
//! gives about 890 k source hosts, 99 k /24s, 520 /16s and 4.65 M distinct
//! label sets.

/// One packet. `ts_ms` is its event time in ms since the stream's epoch.
#[derive(Clone, Copy, Debug)]
pub struct Packet {
    pub ts_ms: i64,
    pub src: u32,
    pub dst: u32,
    pub dport: u16,
    pub proto: u8,
    pub bytes: u16,
}

impl Packet {
    /// The source's /16 and /24 prefixes, as the `src_p16` and `src_p24`
    /// columns hold them (integer division, written in decimal).
    pub fn src_p16(&self) -> u32 {
        self.src / 65_536
    }

    pub fn src_p24(&self) -> u32 {
        self.src / 256
    }
}

const SEED: u64 = 20_261_203;
const ROWS_PER_SECOND: u64 = 20_000;
const SRC_PREFIXES: u64 = 500;
const DST_HOSTS: u64 = 20_000;
const PORTS: u64 = 2_000;
const POPULAR_PORTS: [u16; 16] = [
    443, 80, 53, 22, 25, 123, 8080, 993, 3389, 445, 1935, 8443, 5222, 110, 143, 587,
];

/// A repeating anomaly: active for `length_s` of every `every_s` seconds,
/// starting at `offset_s`, and then `share` of the rows are its packets.
struct Episode {
    kind: EpisodeKind,
    share: f64,
    every_s: i64,
    length_s: i64,
    offset_s: i64,
}

enum EpisodeKind {
    /// `hosts` hosts of one /24 send small TCP packets to random
    /// destinations and ports.
    Scan { hosts: u64 },
    /// `hosts` hosts in each of `src_24s` /24s send to one victim on port 80.
    Ddos { src_24s: u64, hosts: u64 },
}

const EPISODES: [Episode; 2] = [
    Episode {
        kind: EpisodeKind::Scan { hosts: 2 },
        share: 0.03,
        every_s: 300,
        length_s: 60,
        offset_s: 30,
    },
    Episode {
        kind: EpisodeKind::Ddos {
            src_24s: 20,
            hosts: 200,
        },
        share: 0.1,
        every_s: 600,
        length_s: 120,
        offset_s: 200,
    },
];

struct SplitMix(u64);

impl SplitMix {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1).
    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Uniform in [0, n).
    fn below(&mut self, n: u64) -> u64 {
        ((self.next_u64() as u128 * n as u128) >> 64) as u64
    }
}

fn hash(parts: &[u64]) -> u64 {
    parts.iter().fold(0xcbf2_9ce4_8422_2325, |h, part| {
        SplitMix(h ^ part.wrapping_mul(0x100_0000_01b3)).next_u64()
    })
}

/// Zipf over ranks `0..n` with exponent `s`, sampled by its CDF.
struct Zipf {
    cdf: Vec<f64>,
}

impl Zipf {
    fn new(n: u64, s: f64) -> Self {
        let mut total = 0.0;
        let mut cdf: Vec<f64> = (1..=n)
            .map(|k| {
                total += 1.0 / (k as f64).powf(s);
                total
            })
            .collect();
        cdf.iter_mut().for_each(|c| *c /= total);
        Self { cdf }
    }

    fn sample(&self, rng: &mut SplitMix) -> u64 {
        let u = rng.unit();
        self.cdf.partition_point(|&c| c < u).min(self.cdf.len() - 1) as u64
    }
}

/// Rank to id: a seeded bijection of `0..n`.
fn permute(rank: u64, n: u64, salt: u64) -> u64 {
    let mut a = 1_000_003 + 2 * (salt % 1000);
    while gcd(a, n) != 1 {
        a += 2;
    }
    ((rank as u128 * a as u128 + (salt % n) as u128) % n as u128) as u64
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

pub struct Stream {
    prefix: Zipf,
    subnet: Zipf,
    host: Zipf,
    dst: Zipf,
    port: Zipf,
}

impl Stream {
    pub fn new() -> Self {
        Self {
            prefix: Zipf::new(SRC_PREFIXES, 1.1),
            subnet: Zipf::new(256, 1.3),
            host: Zipf::new(256, 1.3),
            dst: Zipf::new(DST_HOSTS, 1.2),
            port: Zipf::new(PORTS, 1.3),
        }
    }

    /// The rows of event seconds `[0, seconds)`, in time order.
    pub fn rows(&self, seconds: i64) -> Vec<Packet> {
        let mut rows = Vec::with_capacity((seconds.max(0) as u64 * ROWS_PER_SECOND) as usize);
        for s in 0..seconds {
            self.rows_of_second(s, &mut rows);
        }
        rows
    }

    /// The /16 of prefix rank `rank`, spread over the address space.
    fn p16(rank: u64) -> u32 {
        permute(rank, 65_536, SEED) as u32
    }

    fn port(rank: u64) -> u16 {
        match POPULAR_PORTS.get(rank as usize) {
            Some(&port) => port,
            None => 1024 + permute(rank, 64_000, SEED ^ 7) as u16,
        }
    }

    /// Destination hosts sit in their own band, so they rarely collide
    /// with sources.
    fn dst_ip(rank: u64) -> u32 {
        (permute(rank, DST_HOSTS, SEED ^ 11) as u32).wrapping_mul(2_654_435_761) | 0x0100_0000
    }

    fn bytes(rng: &mut SplitMix) -> u16 {
        let u = rng.unit();
        if u < 0.45 {
            40 + rng.below(41) as u16
        } else if u < 0.80 {
            1400 + rng.below(101) as u16
        } else {
            (80.0 * (1400.0f64 / 80.0).powf(rng.unit())) as u16
        }
    }

    fn rows_of_second(&self, s: i64, out: &mut Vec<Packet>) {
        let mut rng = SplitMix(hash(&[SEED, 0x5eed, s as u64]));
        // The episodes active in second `s`, with their index and the
        // number of the occurrence (which draws its hosts).
        let active: Vec<(usize, &Episode, u64)> = EPISODES
            .iter()
            .enumerate()
            .filter(|(_, e)| (s - e.offset_s).rem_euclid(e.every_s) < e.length_s)
            .map(|(i, e)| (i, e, (s - e.offset_s).div_euclid(e.every_s) as u64))
            .collect();
        for i in 0..ROWS_PER_SECOND {
            let ts_ms = s * 1000 + (i * 1000 / ROWS_PER_SECOND) as i64;
            let u = rng.unit();
            let mut acc = 0.0;
            let episode = active.iter().find(|(_, e, _)| {
                acc += e.share;
                u < acc
            });
            let packet = match episode {
                None => self.background(ts_ms, &mut rng),
                Some(&(index, episode, occurrence)) => {
                    let h = hash(&[SEED, index as u64, occurrence]);
                    match episode.kind {
                        EpisodeKind::Scan { hosts } => {
                            let p24 = (h >> 8) as u32 & 0x00ff_ffff;
                            let src = (p24 << 8) | (rng.below(hosts) as u32 + 1);
                            let dst = rng.next_u64() as u32;
                            let _sport = rng.below(1000);
                            Packet {
                                ts_ms,
                                src,
                                dst,
                                dport: 1 + rng.below(65_535) as u16,
                                proto: 6,
                                bytes: 40 + rng.below(21) as u16,
                            }
                        }
                        EpisodeKind::Ddos { src_24s, hosts } => {
                            let k = rng.below(src_24s);
                            let p24 = (hash(&[h, k]) >> 8) as u32 & 0x00ff_ffff;
                            let src = (p24 << 8) | rng.below(hosts.min(256)) as u32;
                            let _sport = rng.below(64_000);
                            Packet {
                                ts_ms,
                                src,
                                dst: Self::dst_ip(h % DST_HOSTS.min(100)),
                                dport: 80,
                                proto: if h & 1 == 0 { 6 } else { 17 },
                                bytes: 60 + rng.below(40) as u16,
                            }
                        }
                    }
                }
            };
            out.push(packet);
        }
    }

    /// A packet outside the episodes. The draws keep the original
    /// generator's order (including the unused source port), so the rows
    /// are the evaluation's.
    fn background(&self, ts_ms: i64, rng: &mut SplitMix) -> Packet {
        let p16 = Self::p16(self.prefix.sample(rng));
        let p24 = (p16 << 8) | permute(self.subnet.sample(rng), 256, p16 as u64) as u32;
        let src = (p24 << 8) | permute(self.host.sample(rng), 256, p24 as u64) as u32;
        let dport = Self::port(self.port.sample(rng));
        let proto = if dport == 53 || dport == 123 {
            17
        } else if rng.unit() < 0.02 {
            1
        } else {
            6
        };
        let dst = Self::dst_ip(self.dst.sample(rng));
        let _sport = rng.below(64_000);
        Packet {
            ts_ms,
            src,
            dst,
            dport: if proto == 1 { 0 } else { dport },
            proto,
            bytes: Self::bytes(rng),
        }
    }
}
