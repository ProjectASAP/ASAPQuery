//! What a view's state type means for how its windows are built.

use asap_types::ir::schema::{FieldDataType, Schema};
use asap_types::summary_type::ExactKind;

/// Whether a view of `schema` holds an exact state whose value depends on
/// the order of its samples: a counter (its merge needs inputs consecutive
/// in time, for its resets) or an instant rate (its last two samples have
/// no merge). A latest sample is not: of two states, the later sample
/// wins in any order; of two at one time, the one merged first, so a late
/// sample sent again at a window's latest time leaves it, as Prometheus
/// keeps the first sample at a time. Such a view is not built from collector
/// partials, and its windows are computed again from raw samples when
/// late ones come. The one rule the control plane's placement, the data
/// plane's late merges and its collector views use.
pub fn holds_order_sensitive_state(schema: &Schema) -> bool {
    // By kind, not ASAPPlanner's `merges_groups`: it is false for a latest
    // sample too (its merge takes windows of one series), yet that merge
    // does not depend on their order.
    schema.fields.iter().any(|field| match field.dtype {
        FieldDataType::ExactAggregate(kind, _) => match kind {
            ExactKind::Counter | ExactKind::IRate => true,
            ExactKind::Sum
            | ExactKind::Count
            | ExactKind::Min
            | ExactKind::Max
            | ExactKind::Last
            | ExactKind::LastOrStaleMarker
            // A running mean's windows merge in any order (to rounding).
            | ExactKind::Avg => false,
        },
        _ => false,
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
            (ExactKind::Last, ExactParams::Last),
            (ExactKind::LastOrStaleMarker, ExactParams::LastOrStaleMarker),
            (ExactKind::Avg, ExactParams::Avg),
        ] {
            assert!(!holds(exact(kind, params)), "{kind:?}");
        }
        assert!(!holds(FieldDataType::Sketch(SketchAlgorithm::KLL)));
    }
}
