//! Steps 4 and 5, dead-candidate elimination (concepts doc, section 3): a
//! candidate that is not a query output is dead when it never had a
//! consumer, or when every edge to a consumer fails or reaches a dead
//! consumer; any candidate is dead when every edge on one of its inputs
//! fails or reads a dead producer. Elimination repeats until nothing
//! changes. Each dead candidate is listed with every root cause, one
//! shortest path per failing edge.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use crate::edges::CandidateEdge;
use asap_types::stages::{
    CandidateForMemoGroupId, Memo, MemoGroupId, PruneCause, PrunedLogicalCandidate, RootPruneReason,
};

/// The dead candidates of `memo`, whose possible edges are `edges`, each
/// with its causes, in candidate order.
pub(crate) fn eliminate_dead_candidates(
    memo: &Memo,
    edges: &[CandidateEdge],
) -> Vec<PrunedLogicalCandidate> {
    let graph = EdgeGraph::new(edges);
    let dead = dead_candidates(memo, &graph);
    dead.keys()
        .map(|&candidate| PrunedLogicalCandidate {
            candidate,
            causes: graph.causes(candidate, &dead),
        })
        .collect()
}

/// The dead candidates of `memo`, whose possible edges are `edges`,
/// without their causes (cheaper than [`eliminate_dead_candidates`]).
pub(crate) fn dead_candidate_set(
    memo: &Memo,
    edges: &[CandidateEdge],
) -> BTreeSet<CandidateForMemoGroupId> {
    dead_candidates(memo, &EdgeGraph::new(edges))
        .into_keys()
        .collect()
}

/// Per dead candidate, why, judged against those dead before it: cut off
/// from an input (`Some(input)`), or without a live consumer.
///
/// Elimination goes in rounds, each judging against the candidates dead
/// before it. The first round checks every candidate; a later one checks
/// only the candidates an edge links to one that died in the round before
/// (a candidate with no such edge has the same dead producers and
/// consumers as when it was last judged alive, so it stays alive). The
/// rounds, and so the reasons, are those of rescanning every candidate
/// each round.
fn dead_candidates(
    memo: &Memo,
    graph: &EdgeGraph<'_>,
) -> BTreeMap<CandidateForMemoGroupId, Option<usize>> {
    let outputs = memo.root_groups();
    let mut to_check: BTreeSet<CandidateForMemoGroupId> = every_candidate(memo).collect();
    let mut dead: BTreeMap<CandidateForMemoGroupId, Option<usize>> = BTreeMap::new();
    while !to_check.is_empty() {
        let newly_dead: Vec<(CandidateForMemoGroupId, Option<usize>)> = to_check
            .iter()
            .filter_map(|&candidate| {
                why_dead(memo, graph, &outputs, candidate, &dead).map(|why| (candidate, why))
            })
            .collect();
        dead.extend(newly_dead.iter().copied());
        to_check = newly_dead
            .iter()
            .flat_map(|&(candidate, _)| graph.neighbours(candidate))
            .filter(|neighbour| !dead.contains_key(neighbour))
            .collect();
    }
    #[cfg(test)]
    assert_eq!(
        dead,
        dead_candidates_by_rescanning(memo, graph),
        "eliminating by frontier differs from rescanning every candidate"
    );
    dead
}

/// Every candidate of `memo`, in candidate order.
fn every_candidate(memo: &Memo) -> impl Iterator<Item = CandidateForMemoGroupId> + '_ {
    memo.groups()
        .iter()
        .enumerate()
        .flat_map(|(group, memo_group)| {
            (0..memo_group.candidates.len()).map(move |index_in_group| CandidateForMemoGroupId {
                group: MemoGroupId(group as u32),
                index_in_group,
            })
        })
}

/// Why `candidate` is dead against `dead`: cut off from an input
/// (`Some(Some(input))`), or not in a query output group (`outputs`) and
/// without a live consumer (`Some(None)`); `None` when it is alive.
fn why_dead(
    memo: &Memo,
    graph: &EdgeGraph<'_>,
    outputs: &BTreeSet<MemoGroupId>,
    candidate: CandidateForMemoGroupId,
    dead: &BTreeMap<CandidateForMemoGroupId, Option<usize>>,
) -> Option<Option<usize>> {
    if let Some(input) = graph.cut_off_input(memo, candidate, dead) {
        Some(Some(input))
    } else if !outputs.contains(&candidate.group) && !graph.has_live_consumer(candidate, dead) {
        Some(None)
    } else {
        None
    }
}

/// [`dead_candidates`] rescanning every candidate each round: the
/// reference a faster elimination must agree with. The tests check the
/// two agree on every memo they eliminate over.
#[cfg(test)]
fn dead_candidates_by_rescanning(
    memo: &Memo,
    graph: &EdgeGraph<'_>,
) -> BTreeMap<CandidateForMemoGroupId, Option<usize>> {
    let outputs = memo.root_groups();
    let mut dead: BTreeMap<CandidateForMemoGroupId, Option<usize>> = BTreeMap::new();
    loop {
        let newly_dead: Vec<(CandidateForMemoGroupId, Option<usize>)> = every_candidate(memo)
            .filter(|candidate| !dead.contains_key(candidate))
            .filter_map(|candidate| {
                why_dead(memo, graph, &outputs, candidate, &dead).map(|why| (candidate, why))
            })
            .collect();
        if newly_dead.is_empty() {
            break;
        }
        dead.extend(newly_dead);
    }
    dead
}

/// `edges` by producer and by (consumer, input).
struct EdgeGraph<'a> {
    by_producer: HashMap<CandidateForMemoGroupId, Vec<&'a CandidateEdge>>,
    by_consumer_input: HashMap<(CandidateForMemoGroupId, usize), Vec<&'a CandidateEdge>>,
    /// Per consumer, the producers of its edges, on every input.
    producers_of: HashMap<CandidateForMemoGroupId, Vec<CandidateForMemoGroupId>>,
}

impl<'a> EdgeGraph<'a> {
    fn new(edges: &'a [CandidateEdge]) -> Self {
        let mut graph = Self {
            by_producer: HashMap::new(),
            by_consumer_input: HashMap::new(),
            producers_of: HashMap::new(),
        };
        for edge in edges {
            graph
                .by_producer
                .entry(edge.producer)
                .or_default()
                .push(edge);
            graph
                .by_consumer_input
                .entry((edge.consumer, edge.input))
                .or_default()
                .push(edge);
            graph
                .producers_of
                .entry(edge.consumer)
                .or_default()
                .push(edge.producer);
        }
        graph
    }

    /// The candidates an edge links to `candidate`: its consumers and its
    /// producers. Only their judgement can change when `candidate` dies.
    fn neighbours(
        &self,
        candidate: CandidateForMemoGroupId,
    ) -> impl Iterator<Item = CandidateForMemoGroupId> + '_ {
        let consumers = self
            .by_producer
            .get(&candidate)
            .into_iter()
            .flatten()
            .map(|edge| edge.consumer);
        let producers = self
            .producers_of
            .get(&candidate)
            .into_iter()
            .flatten()
            .copied();
        consumers.chain(producers)
    }

    /// Whether `candidate` has a satisfied edge into a consumer not in `dead`.
    fn has_live_consumer(
        &self,
        candidate: CandidateForMemoGroupId,
        dead: &BTreeMap<CandidateForMemoGroupId, Option<usize>>,
    ) -> bool {
        self.by_producer.get(&candidate).is_some_and(|edges| {
            edges
                .iter()
                .any(|edge| edge.satisfies.is_ok() && !dead.contains_key(&edge.consumer))
        })
    }

    /// The first input of `candidate` with no satisfied edge from a producer
    /// not in `dead`: every edge on it is cut (the metric rule, a missed
    /// requirement) or reads an eliminated producer.
    fn cut_off_input(
        &self,
        memo: &Memo,
        candidate: CandidateForMemoGroupId,
        dead: &BTreeMap<CandidateForMemoGroupId, Option<usize>>,
    ) -> Option<usize> {
        (0..memo
            .candidate(candidate)
            .expression
            .operator
            .children()
            .len())
            .find(|&input| {
                !self
                    .by_consumer_input
                    .get(&(candidate, input))
                    .is_some_and(|edges| {
                        edges.iter().any(|edge| {
                            edge.satisfies.is_ok() && !dead.contains_key(&edge.producer)
                        })
                    })
            })
    }

    /// Every root cause of dead `candidate`, breadth first, so each failing
    /// edge is reached by a shortest path: a candidate cut off from an
    /// input (`dead`) is traced along that input's edges, through
    /// eliminated producers; any other through its consumer edges and
    /// eliminated consumers, ending in `NoConsumer` at one that never had a
    /// consumer.
    fn causes(
        &self,
        candidate: CandidateForMemoGroupId,
        dead: &BTreeMap<CandidateForMemoGroupId, Option<usize>>,
    ) -> Vec<PruneCause> {
        let mut causes = Vec::new();
        let mut visited = BTreeSet::from([candidate]);
        let mut queue = VecDeque::from([(candidate, Vec::new())]);
        while let Some((at, path)) = queue.pop_front() {
            // A candidate cut off from an input is traced to its producers,
            // any other to its consumers.
            let edges = match dead[&at] {
                Some(input) => match self.by_consumer_input.get(&(at, input)) {
                    Some(edges) => edges.as_slice(),
                    // The input has no producer edge (e.g. a Count-Min
                    // state no build is listed for).
                    None => {
                        causes.push(PruneCause {
                            through_pruned_candidates: path,
                            root: RootPruneReason::InputHasNoProducer {
                                consumer: at,
                                input,
                            },
                        });
                        continue;
                    }
                },
                None => match self.by_producer.get(&at) {
                    Some(edges) => edges.as_slice(),
                    None => {
                        causes.push(PruneCause {
                            through_pruned_candidates: path,
                            root: RootPruneReason::NoConsumer,
                        });
                        continue;
                    }
                },
            };
            for edge in edges {
                match &edge.satisfies {
                    Err(reason) => causes.push(PruneCause {
                        through_pruned_candidates: path.clone(),
                        root: reason.clone(),
                    }),
                    // A satisfied edge of a dead candidate leads to a dead
                    // consumer or producer.
                    Ok(()) => {
                        let next = match dead[&at] {
                            Some(_) => edge.producer,
                            None => edge.consumer,
                        };
                        if visited.insert(next) {
                            let mut further = path.clone();
                            further.push(next);
                            queue.push_back((next, further));
                        }
                    }
                }
            }
        }
        causes
    }
}
