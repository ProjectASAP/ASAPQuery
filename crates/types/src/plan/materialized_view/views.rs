//! The materialized views of a DAG and their refresh groups and windows
//! ([`PhysicalASAPDAG::materialized_views`],
//! [`PhysicalASAPDAG::ingestion_refresh_groups`],
//! [`PhysicalASAPDAG::refresh_window`]), derived over one index of the DAG
//! ([`ViewIndex`]).

use std::collections::{HashMap, HashSet};

use super::{
    IngestionRefresh, IngestionRefreshGroup, InstallableDagError, MaterializedView,
    MaterializedViewInputs, MaterializedViewRefresh, RefreshWindow, ViewStateKey,
};
use crate::ir::operator::asap::ASAPOp;
use crate::ir::operator::free_variable_join::FreeVariableJoin;
use crate::ir::operator::node::Operator;
use crate::ir::operator::non_asap::NonASAPOp;
use crate::ir::properties::execution_data_state::ExecutionTiming;
use crate::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPDAGNode, PhysicalASAPNodeId};
use crate::plan::time_window::{self, InputRows, TimeIndexedPlan, TimeWindow};

impl PhysicalASAPDAG {
    /// Every materialized view, in dependency order (each after the views
    /// it reads), with its refresh mode, coverage, inputs and the node's
    /// `retention_ms`. Validates the DAG and checks that every raw-data
    /// window it reads has a supported shape and that each view's retention
    /// covers what the `TimeRange`s and `TimeShift`s above it read back.
    /// O(views · nodes) for the inputs, plus O(nodes + edges).
    pub fn materialized_views(&self) -> Result<Vec<MaterializedView>, InstallableDagError> {
        if let Some(node) = self
            .nodes
            .iter()
            .find(|node| node.is_view() && node.retention_ms.is_none())
        {
            return Err(InstallableDagError::ViewWithoutRetention { node_id: node.id });
        }
        self.validate()?;
        let index = ViewIndex::new(self);
        let views = index.views()?;
        for view in &views {
            // A view read at a time not relative to the evaluation (`@`) is
            // read unbounded, which no retention covers; it is not checked.
            // A view refreshed once is kept until the plan is removed.
            let Some(retention_ms) = view.retention_ms else {
                continue;
            };
            if index
                .read_back_ms(view.node_id)
                .is_some_and(|read_back_ms| retention_ms < read_back_ms)
            {
                return Err(InstallableDagError::ViewRetentionTooShort {
                    node_id: view.node_id,
                });
            }
        }
        Ok(views)
    }

    /// The views refreshed at ingestion, by refresh group: the views with
    /// one [`IngestionRefresh`] ([`Self::ingestion_refresh`]) form one
    /// group, which a runtime refreshes with one ingestion run per window,
    /// or once ([`IngestionRefreshGroup`]); a `NoWindow` view is a group
    /// of its own. Each group lists its views in dependency
    /// order and comes after the groups whose views it reads. Errs as
    /// [`Self::materialized_views`].
    pub fn ingestion_refresh_groups(
        &self,
    ) -> Result<Vec<IngestionRefreshGroup>, InstallableDagError> {
        Ok(self.ingestion_refresh_groups_of(&self.materialized_views()?))
    }

    /// [`Self::ingestion_refresh_groups`] of `views`, this DAG's
    /// materialized views ([`Self::materialized_views`]), for a caller that
    /// already derived them.
    pub fn ingestion_refresh_groups_of(
        &self,
        views: &[MaterializedView],
    ) -> Vec<IngestionRefreshGroup> {
        let views: Vec<MaterializedView> = views
            .iter()
            .filter(|view| view.refresh == MaterializedViewRefresh::AtIngestion)
            .cloned()
            .collect();
        let mut groups: Vec<IngestionRefreshGroup> = Vec::new();
        let mut group_by_refresh: HashMap<IngestionRefresh, usize> = HashMap::new();
        let mut group_by_view: HashMap<PhysicalASAPNodeId, usize> = HashMap::new();
        for view in views {
            let refresh = self.ingestion_refresh(view.node_id);
            let shared = refresh != IngestionRefresh::NoWindow;
            let group = match group_by_refresh.get(&refresh).filter(|_| shared) {
                Some(&group) => group,
                None => {
                    groups.push(IngestionRefreshGroup {
                        refresh,
                        views: Vec::new(),
                    });
                    if shared {
                        group_by_refresh.insert(refresh, groups.len() - 1);
                    }
                    groups.len() - 1
                }
            };
            group_by_view.insert(view.node_id, group);
            groups[group].views.push(view);
        }
        // The other groups each group reads views of.
        let reads: Vec<Vec<usize>> = groups
            .iter()
            .enumerate()
            .map(|(group, of)| {
                of.views
                    .iter()
                    .flat_map(|view| &view.inputs.materialized_views)
                    .filter_map(|read| group_by_view.get(read).copied())
                    .filter(|&read| read != group)
                    .collect()
            })
            .collect();
        // Each group after those it reads: a depth-first postorder. A view's
        // window holds the windows of the views it reads, all ending where
        // it ends, so two groups never read each other.
        fn visit(group: usize, reads: &[Vec<usize>], placed: &mut [bool], order: &mut Vec<usize>) {
            if std::mem::replace(&mut placed[group], true) {
                return;
            }
            for &read in &reads[group] {
                visit(read, reads, placed, order);
            }
            order.push(group);
        }
        let mut placed = vec![false; groups.len()];
        let mut order = Vec::with_capacity(groups.len());
        for group in 0..groups.len() {
            visit(group, &reads, &mut placed, &mut order);
        }
        let mut groups: Vec<Option<IngestionRefreshGroup>> = groups.into_iter().map(Some).collect();
        order
            .into_iter()
            .filter_map(|group| groups[group].take())
            .collect()
    }

    /// The refresh window of `node` ([`RefreshWindow::computed_from`] over
    /// this DAG). O(nodes + edges) per window walked.
    pub fn refresh_window(&self, node: PhysicalASAPNodeId) -> Option<RefreshWindow> {
        RefreshWindow::computed_from(self, node)
    }

    /// The ingestion runs that refresh `node`
    /// ([`IngestionRefresh::computed_from`] over this DAG).
    pub fn ingestion_refresh(&self, node: PhysicalASAPNodeId) -> IngestionRefresh {
        IngestionRefresh::computed_from(self, node)
    }
}

/// The nodes of a DAG by id, each node's inputs in edge order, and two facts every raw-data window check reads, computed in one
/// pass each over the DAG (O(nodes + edges)); it walks down from each
/// window to check its shape.
pub(super) struct ViewIndex<'a> {
    pub(super) dag: &'a PhysicalASAPDAG,
    pub(super) nodes: HashMap<PhysicalASAPNodeId, &'a PhysicalASAPDAGNode>,
    pub(super) inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
    /// Every node after its inputs, from the DAG's node order.
    pub(super) children_first: Vec<PhysicalASAPNodeId>,
    /// The nodes whose rows come from raw data: a `Scan` is reachable below
    /// them without passing a `TimeRange` or `SummaryTumblingWindowChain`.
    pub(super) reading_raw_data: HashSet<PhysicalASAPNodeId>,
    /// The nodes with a `TimeShift`, `TimeRange` or `PromqlSubquery` above
    /// them, which evaluates them at other times than the evaluation time.
    pub(super) re_timed_from_above: HashSet<PhysicalASAPNodeId>,
}

/// Whether `operator` evaluates its input at other times than its own.
fn re_times_its_input(operator: &Operator<PhysicalASAPNodeId>) -> bool {
    matches!(
        operator,
        Operator::NonASAP(
            NonASAPOp::TimeShift { .. }
                | NonASAPOp::TimeRange { .. }
                | NonASAPOp::PromqlSubquery { .. }
        )
    )
}

impl<'a> ViewIndex<'a> {
    pub(super) fn new(dag: &'a PhysicalASAPDAG) -> Self {
        let nodes: HashMap<_, _> = dag.nodes.iter().map(|n| (n.id, n)).collect();
        let mut inputs: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
        for edge in &dag.edges {
            inputs.entry(edge.consumer).or_default().push(edge.producer);
        }
        // Every node after its inputs: an iterative depth-first postorder.
        let mut children_first = Vec::with_capacity(dag.nodes.len());
        let mut visited = HashSet::new();
        for node in &dag.nodes {
            let mut pending = vec![(node.id, false)];
            while let Some((id, inputs_done)) = pending.pop() {
                if inputs_done {
                    children_first.push(id);
                } else if visited.insert(id) {
                    pending.push((id, true));
                    for &input in inputs.get(&id).into_iter().flatten() {
                        pending.push((input, false));
                    }
                }
            }
        }
        let payload = |id: &PhysicalASAPNodeId| nodes.get(id).map(|node| &node.payload);
        let mut reading_raw_data = HashSet::new();
        for id in &children_first {
            let reads = inputs
                .get(id)
                .into_iter()
                .flatten()
                .any(|input| match payload(input) {
                    Some(Operator::NonASAP(NonASAPOp::Scan { .. })) => true,
                    // A window (`TimeRange`, chain) between it and the raw
                    // data: it reads the window's output, not raw rows.
                    Some(operator) if operator.covered_window_ms().is_some() => false,
                    // Any other operator passes on whether its input reads
                    // raw data.
                    Some(_) | None => reading_raw_data.contains(input),
                });
            if reads {
                reading_raw_data.insert(*id);
            }
        }
        let mut re_timed_from_above = HashSet::new();
        for id in children_first.iter().rev() {
            if re_timed_from_above.contains(id) || payload(id).is_some_and(re_times_its_input) {
                re_timed_from_above.extend(inputs.get(id).into_iter().flatten().copied());
            }
        }
        ViewIndex {
            dag,
            nodes,
            inputs,
            children_first,
            reading_raw_data,
            re_timed_from_above,
        }
    }

    pub(super) fn relational(
        &self,
        id: PhysicalASAPNodeId,
    ) -> Option<&'a NonASAPOp<PhysicalASAPNodeId>> {
        match &self.nodes.get(&id)?.payload {
            Operator::NonASAP(op) => Some(op),
            Operator::ASAP(_) => None,
        }
    }

    /// Node `id` as a free variable's key selection (a semi- or anti-join with a
    /// free variable relation), if it is one.
    pub(super) fn free_variable_join(
        &self,
        id: PhysicalASAPNodeId,
    ) -> Option<FreeVariableJoin<'a, PhysicalASAPNodeId>> {
        self.relational(id)?.free_variable_join_where(|right| {
            self.nodes
                .get(right)
                .is_some_and(|node| node.payload.is_free_variable_relation())
        })
    }

    pub(super) fn only_input(&self, id: PhysicalASAPNodeId) -> Option<PhysicalASAPNodeId> {
        match self.inputs.get(&id).map(Vec::as_slice) {
            Some([input]) => Some(*input),
            _ => None,
        }
    }

    /// Every materialized view, in dependency order, with the node's
    /// `retention_ms` (0 when unset), after checking the DAG's raw-data
    /// windows.
    pub(super) fn views(&self) -> Result<Vec<MaterializedView>, InstallableDagError> {
        self.check_raw_data_windows()?;
        let views: HashSet<PhysicalASAPNodeId> = self
            .dag
            .nodes
            .iter()
            .filter(|node| node.is_view())
            .map(|node| node.id)
            .collect();
        let plan_id = self.dag.plan_id();
        let mut derived = Vec::new();
        for &id in self.children_first.iter().filter(|id| views.contains(id)) {
            let node = self.nodes[&id];
            let inputs = self.inputs_of_view(id, &views)?;
            let refreshed_at_ingestion = node.output_state.timing == ExecutionTiming::IngestionTime;
            if refreshed_at_ingestion
                && self.dag.ingestion_refresh(id) == IngestionRefresh::NoWindow
                && time_window::anchor_below_any(self.dag, id)
            {
                return Err(
                    InstallableDagError::IngestionBuildReadsWindowsOfDifferentAnchors {
                        node_id: id,
                    },
                );
            }
            if refreshed_at_ingestion {
                // An ingestion run builds the windows ending at its end, so
                // every window the view reads must end at one offset.
                let mut end_offsets_ms: Vec<u64> = self
                    .windows_computed_from(id)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|window| window.ends_before_evaluation_ms)
                    .collect();
                end_offsets_ms.sort_unstable();
                end_offsets_ms.dedup();
                if end_offsets_ms.len() > 1 {
                    return Err(
                        InstallableDagError::IngestionBuildReadsWindowsOfDifferentOffsets {
                            node_id: id,
                            end_offsets_ms,
                        },
                    );
                }
            }
            let coverage = node.view_coverage.clone().ok_or_else(|| {
                InstallableDagError::ViewWithoutCoverage {
                    node_id: id,
                    reason: "the plan node carries no view_coverage".into(),
                }
            })?;
            let view_state_key = ViewStateKey::of_view(node, &coverage, &self.nodes);
            derived.push(MaterializedView {
                node_id: id,
                plan_id: plan_id.clone(),
                view_state_key,
                refresh: if refreshed_at_ingestion {
                    MaterializedViewRefresh::AtIngestion
                } else {
                    MaterializedViewRefresh::OnFirstRead
                },
                // A view refreshed once is kept until the plan is removed.
                retention_ms: match self.dag.ingestion_refresh(id) {
                    IngestionRefresh::Once(_) if refreshed_at_ingestion => None,
                    _ => Some(node.retention_ms.unwrap_or(0)),
                },
                coverage,
                inputs,
            });
        }
        Ok(derived)
    }

    /// The windows of input rows `node`'s result is computed from
    /// ([`time_window::windows_computed_from`]): a chain its own tumbling
    /// window; any other node each `TimeRange` below it and each chain below
    /// it reached without passing a `TimeRange`. `None` when one is read
    /// through an `@` anchor or a negative offset.
    fn windows_computed_from(&self, node: PhysicalASAPNodeId) -> Option<Vec<TimeWindow>> {
        time_window::windows_computed_from(self.dag, node)
    }

    /// How far back from the evaluation time the readers of `node` read it
    /// ([`time_window::read_back_ms`] without a span): the most any reaches back.
    /// `None`, unbounded, when `node` is a root, a root reads it through
    /// nodes that read what their readers read ([`Self::read_through_a_root`]),
    /// a reader at a time not relative to the evaluation (`@`) reads it, or,
    /// for a raw-data `Scan`, a reader other than a window (a `TimeRange` or
    /// an ingestion-time chain).
    ///
    /// Example: a `Scan` read by `TimeShift(1m) -> TimeRange(5m)`: 360,000.
    pub(super) fn read_back_ms(&self, node: PhysicalASAPNodeId) -> Option<u64> {
        if self.dag.roots.contains(&node) || self.read_through_a_root(node) {
            return None;
        }
        time_window::read_back_ms(self.dag, node, |_| 0)
    }

    /// Whether a query root reads `node` through nodes that each read what
    /// their readers read (`WhatItsReadersRead`: a query-time `TimeShift` or
    /// chain), the root among them. The query reads the root's output at the
    /// evaluation time, so nothing above it bounds what it reads: `node` is
    /// read unbounded. A shift stored at ingestion time reads its input's
    /// newest output whatever reads it, so a path stops there.
    ///
    /// Example: a query-time `Scan` read by `TimeShift(5m)`, the query's
    /// root: true.
    fn read_through_a_root(&self, node: PhysicalASAPNodeId) -> bool {
        let mut pending = vec![node];
        let mut seen = HashSet::new();
        while let Some(id) = pending.pop() {
            if !seen.insert(id) {
                continue;
            }
            for reader in self.dag.readers_of(id) {
                if self.dag.input_time_access(reader).reads == InputRows::WhatItsReadersRead {
                    if self.dag.roots.contains(&reader) {
                        return true;
                    }
                    pending.push(reader);
                }
            }
        }
        false
    }

    /// What view `node`'s refresh reads: below it, each view (`views`) it
    /// reaches without passing another, in node order; a chain reading raw
    /// data none. Checks the shape of each raw-data window it reads (its
    /// tumbling window over raw data, or each raw-data `TimeRange` it
    /// reaches without passing a view), and that it reads no `Scan` outside
    /// one.
    fn inputs_of_view(
        &self,
        node: PhysicalASAPNodeId,
        views: &HashSet<PhysicalASAPNodeId>,
    ) -> Result<MaterializedViewInputs, InstallableDagError> {
        if let Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. }) =
            &self.nodes[&node].payload
        {
            if self.reading_raw_data.contains(&node) {
                self.check_raw_window_below(node)?;
                return Ok(MaterializedViewInputs {
                    materialized_views: Vec::new(),
                });
            }
        }
        let mut raw_ranges = Vec::new();
        let mut view_inputs = Vec::new();
        let mut seen = HashSet::new();
        let mut pending: Vec<PhysicalASAPNodeId> = self
            .inputs
            .get(&node)
            .into_iter()
            .flatten()
            .copied()
            .collect();
        while let Some(id) = pending.pop() {
            if !seen.insert(id) {
                continue;
            }
            if views.contains(&id) {
                view_inputs.push(id);
                continue;
            }
            match self.relational(id) {
                Some(NonASAPOp::TimeRange { .. }) if self.reading_raw_data.contains(&id) => {
                    raw_ranges.push(id);
                    continue;
                }
                Some(NonASAPOp::Scan { .. }) => {
                    return Err(InstallableDagError::ViewReadsUnwindowedSource { node_id: node })
                }
                _ => pending.extend(self.inputs.get(&id).into_iter().flatten().copied()),
            }
        }
        raw_ranges.sort_unstable();
        view_inputs.sort_unstable();
        for range in raw_ranges {
            self.check_raw_window_at(range)?;
        }
        Ok(MaterializedViewInputs {
            materialized_views: view_inputs,
        })
    }
}
