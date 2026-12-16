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
