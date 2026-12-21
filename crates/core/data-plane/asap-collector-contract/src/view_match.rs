//! What a receiver matches a collector view state to an installed view by:
//! the view's [`ViewMatchKey`], sent as two metadata texts of the state's
//! metric ([`crate::metadata::VIEW_STATE_KEY`],
//! [`crate::metadata::VIEW_SELECTION`]).

use asap_types::ir::properties::selection::SelectionBox;
use asap_types::plan::materialized_view::{MaterializedView, ViewStateKey};
use asap_types::plan::physical_asap_dag::PhysicalASAPNodeId;

/// A view's `(ViewStateKey, concrete selection)`: two views with equal match
/// keys hold interchangeable states, in any plan, so a receiver stores a
/// state under the installed view of its match key.
///
/// The selection is the view's coverage selection (`ViewCoverage::selection`).
/// A collector view is a `SummaryTumblingWindowChain` over a `Scan`: its
/// windows are in its key and each state names its own window, so its
/// selection holds only label constraints and is its concrete selection.
///
/// Example: `quantile_over_time(0.99, data{job="a"}[1m])` and the same query
/// over `job="b"` plan two views with one key; their selections are
/// `[{job in ["a"]}]` and `[{job in ["b"]}]`, so two match keys.
///
/// Equality is structural: the planner's value order counts, so a planner
/// that writes one value set in two orders (`job=~"a|b"`, `job=~"b|a"`)
/// makes two match keys.
#[derive(Debug, Clone)]
pub struct ViewMatchKey {
    /// The planner's `ViewStateKey` of the view.
    pub view_state_key: ViewStateKey,
    /// The rows that went in.
    pub selection: Vec<SelectionBox>,
}

impl ViewMatchKey {
    /// The match key of `view`: its view state key and its coverage's
    /// selection.
    pub fn of_view(view: &MaterializedView) -> Self {
        Self {
            view_state_key: view.view_state_key().clone(),
            selection: view.coverage().selection().to_vec(),
        }
    }

    /// Whether a state that names `view_state_key` and `selection` belongs
    /// to the view of this match key. The one definition of match key
    /// equality.
    pub fn matches(&self, view_state_key: &ViewStateKey, selection: &[SelectionBox]) -> bool {
        self.view_state_key == *view_state_key && self.selection == selection
    }

    /// The texts of `asap.view_state_key` and `asap.view_selection`: each
    /// part's JSON (serde).
    pub fn to_metadata_texts(&self) -> Result<(String, String), serde_json::Error> {
        Ok((
            serde_json::to_string(&self.view_state_key)?,
            serde_json::to_string(&self.selection)?,
        ))
    }

    /// The match key in a state's `asap.view_state_key` and
    /// `asap.view_selection` texts ([`Self::to_metadata_texts`]). Errs,
    /// saying which, for a text that is not that part's JSON.
    pub fn from_metadata_texts(view_state_key: &str, view_selection: &str) -> Result<Self, String> {
        Ok(Self {
            view_state_key: serde_json::from_str(view_state_key)
                .map_err(|e| format!("{}: {e}", crate::metadata::VIEW_STATE_KEY))?,
            selection: serde_json::from_str(view_selection)
                .map_err(|e| format!("{}: {e}", crate::metadata::VIEW_SELECTION))?,
        })
    }
}

impl PartialEq for ViewMatchKey {
    fn eq(&self, other: &Self) -> bool {
        self.matches(&other.view_state_key, &other.selection)
    }
}

/// `views` sorted by node id, or the first two of them, by node id, whose
/// match keys are equal. A receiver could not tell the states of two such
/// views apart, so a plan that has them is refused.
pub fn distinct_match_keys(
    mut views: Vec<(ViewMatchKey, PhysicalASAPNodeId)>,
) -> Result<Vec<(ViewMatchKey, PhysicalASAPNodeId)>, SharedMatchKey> {
    views.sort_by_key(|&(_, id)| id);
    for (at, (key, id)) in views.iter().enumerate() {
        if let Some((_, earlier)) = views[..at].iter().find(|(earlier, _)| earlier == key) {
            return Err(SharedMatchKey {
                first: *earlier,
                second: *id,
            });
        }
    }
    Ok(views)
}

/// Two views of one match key, which [`distinct_match_keys`] refuses: bad
/// input, a plan whose view states a receiver could not tell apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedMatchKey {
    /// The lower node id of the two.
    pub first: PhysicalASAPNodeId,
    /// The higher node id of the two.
    pub second: PhysicalASAPNodeId,
}

impl std::fmt::Display for SharedMatchKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "collector views {} and {} have one view state key and selection: \
             their states could not be told apart",
            self.first, self.second
        )
    }
}

impl std::error::Error for SharedMatchKey {}

#[cfg(test)]
mod tests {
    use super::*;

    /// A selection's text: one box `{region in ["r0"]}` over `data`.
    const REGION_R0: &str = r#"[{"columns":[{"column":{"source":{"TimeSeries":{"metric":"data"}},"scan_ordinal":0,"column":"region"},"constraint":{"in":[{"Utf8":"r0"}]}}]}]"#;
    const KEY: &str = r#"{"definition_id":"4a89","state_format_version":2,"window":{"tumbling":{"width_ms":5000}},"logical_properties":{"parameters":{"DDSketch":{"alpha":0.05}}}}"#;

    /// The texts read back into the match key they were written from, and
    /// are written back as the same texts.
    #[test]
    fn metadata_texts_round_trip() {
        let key = ViewMatchKey::from_metadata_texts(KEY, REGION_R0).unwrap();
        assert_eq!(key.selection.len(), 1);
        let (key_text, selection_text) = key.to_metadata_texts().unwrap();
        assert_eq!(selection_text, REGION_R0);
        assert_eq!(
            ViewMatchKey::from_metadata_texts(&key_text, &selection_text).unwrap(),
            key
        );
        let r1 = ViewMatchKey::from_metadata_texts(KEY, &REGION_R0.replace("r0", "r1")).unwrap();
        assert_ne!(r1, key);
        assert_eq!(r1.view_state_key, key.view_state_key);
    }

    /// Views that differ by their selection come back sorted by node id;
    /// two views of one match key are refused, the lower node id first.
    #[test]
    fn distinct_match_keys_refuses_two_views_of_one_key() {
        let r0 = ViewMatchKey::from_metadata_texts(KEY, REGION_R0).unwrap();
        let r1 = ViewMatchKey::from_metadata_texts(KEY, &REGION_R0.replace("r0", "r1")).unwrap();
        let ids: Vec<PhysicalASAPNodeId> =
            distinct_match_keys(vec![(r1.clone(), 3), (r0.clone(), 1)])
                .unwrap()
                .into_iter()
                .map(|(_, id)| id)
                .collect();
        assert_eq!(ids, [1, 3]);
        let shared = distinct_match_keys(vec![(r0.clone(), 5), (r1, 3), (r0, 1)]).unwrap_err();
        assert_eq!(
            shared,
            SharedMatchKey {
                first: 1,
                second: 5
            }
        );
        assert_eq!(
            shared.to_string(),
            "collector views 1 and 5 have one view state key and selection: \
             their states could not be told apart"
        );
    }

    /// A text that is not its part's JSON is refused, naming the part.
    #[test]
    fn bad_texts_are_refused() {
        let err = ViewMatchKey::from_metadata_texts(KEY, "{}").unwrap_err();
        assert!(err.starts_with("asap.view_selection"), "{err}");
        let err = ViewMatchKey::from_metadata_texts("[]", REGION_R0).unwrap_err();
        assert!(err.starts_with("asap.view_state_key"), "{err}");
    }

    /// A key of states written in another state format (or in format 1,
    /// before keys named one) is refused: its states would be misread.
    #[test]
    fn keys_of_another_state_format_are_refused() {
        for (key, refusal) in [
            (
                KEY.replace(r#""state_format_version":2,"#, ""),
                "missing field `state_format_version`",
            ),
            (
                KEY.replace(r#""state_format_version":2"#, r#""state_format_version":1"#),
                "view states written in state format 1, this build reads state format 2",
            ),
        ] {
            let err = ViewMatchKey::from_metadata_texts(&key, REGION_R0).unwrap_err();
            assert!(err.starts_with("asap.view_state_key"), "{err}");
            assert!(err.contains(refusal), "{err}");
        }
    }
}
