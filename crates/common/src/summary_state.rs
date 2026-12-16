//! What a view's state type means for how its windows are built.

use asap_types::ir::schema::{FieldDataType, Schema};
use asap_types::summary_type::SummaryTypeCapability;

/// Whether a view of `schema` holds an exact state whose value depends on
/// the order of its samples: ASAPPlanner's
/// `SummaryTypeCapability::merges_groups` is false for its family, because
/// the family's merge needs inputs consecutive in time (a counter's resets)
/// or it has no merge (an instant rate's last two samples). Such a view is
/// not built from collector partials, and its windows are computed again
/// from raw samples when late ones come. The one rule the control plane's
/// placement, the data plane's late merges and its collector views use.
pub fn holds_order_sensitive_state(schema: &Schema) -> bool {
    schema.fields.iter().any(|field| {
        matches!(field.dtype, FieldDataType::ExactAggregate(..))
            && !SummaryTypeCapability::merges_groups(&field.dtype)
    })
}

#[cfg(test)]
mod tests {
    use asap_types::ir::schema::{Field, FieldDataType, Schema};
    use asap_types::summary_type::{ExactKind, ExactParams, SketchAlgorithm};

    use super::holds_order_sensitive_state;

    #[test]
    fn counter_and_irate_states_are_order_sensitive_and_no_other_is() {
        let holds = |dtype| {
            holds_order_sensitive_state(&Schema::new(vec![Field::new("state", dtype, false)]))
        };
        let exact = |kind, params| FieldDataType::ExactAggregate(kind, params);
        assert!(holds(exact(ExactKind::Counter, ExactParams::Counter)));
        assert!(holds(exact(ExactKind::IRate, ExactParams::IRate)));
        for (kind, params) in [
            (ExactKind::Sum, ExactParams::Sum),
            (ExactKind::Count, ExactParams::Count),
            (ExactKind::Min, ExactParams::Min),
            (ExactKind::Max, ExactParams::Max),
        ] {
            assert!(!holds(exact(kind, params)), "{kind:?}");
        }
        assert!(!holds(FieldDataType::Sketch(SketchAlgorithm::KLL)));
    }
}
