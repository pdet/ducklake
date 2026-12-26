#include "storage/ducklake_catalog.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/execution/operator/persistent/physical_merge_into.hpp"
#include "storage/ducklake_delete.hpp"

namespace duckdb {

//! The delete of an UPDATE or DELETE action that was planned in a shared transaction
static DuckLakeDelete &GetSharedDelete(MergeIntoOperator &action) {
	if (action.action_type == MergeActionType::MERGE_DELETE) {
		return action.op->Cast<DuckLakeDelete>();
	}
	auto &split = action.op->children[0].get().Cast<PhysicalMergeInto>();
	return *split.actions[0]->op->Cast<DuckLakeInsert>().delete_op;
}

PhysicalOperator &DuckLakeCatalog::PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
                                                 LogicalMergeInto &op, PhysicalOperator &plan) {
	// DuckLake writes a deletion file per data file, so it can apply at most one UPDATE/DELETE to a given row
	idx_t update_delete_count = 0;
	for (auto &entry : op.actions) {
		for (auto &action : entry.second) {
			if (action->action_type == MergeActionType::MERGE_UPDATE ||
			    action->action_type == MergeActionType::MERGE_DELETE) {
				update_delete_count++;
			}
		}
	}
	if (update_delete_count > 1) {
		throw NotImplementedException("MERGE INTO with DuckLake only supports a single UPDATE/DELETE action currently");
	}
	auto &merge_into = Catalog::PlanMergeInto(context, planner, op, plan).Cast<PhysicalMergeInto>();
	// DuckLake inserts write files of their own, so multiple inserting actions can run concurrently
	merge_into.parallel = true;
	merge_into.serialize_actions = false;
	for (auto &action : merge_into.actions) {
		if (action->source) {
			action->source->parallel = true;
		}
		if (action->action_type == MergeActionType::MERGE_INSERT) {
			action->op->Cast<DuckLakeInsert>().reads_table = true;
		}
	}
	if (!context.transaction.IsInSharedTransaction()) {
		return merge_into;
	}
	if (update_delete_count == 0) {
		// a merge that only inserts has no delete map of its own
		DuckLakeDelete::AddStatementScans(plan, *this, make_shared_ptr<DuckLakeDeleteMap>());
		return merge_into;
	}
	optional_ptr<DuckLakeDelete> delete_op;
	for (auto &action : merge_into.actions) {
		if (action->action_type == MergeActionType::MERGE_UPDATE ||
		    action->action_type == MergeActionType::MERGE_DELETE) {
			delete_op = GetSharedDelete(*action);
		}
	}
	DuckLakeDelete::AddStatementScans(plan, *this, delete_op->delete_map);
	// the inserts and the count of the merge depend on the rows that it deletes
	delete_op->replaces_rows = true;
	for (auto &action : merge_into.actions) {
		if (action->action_type == MergeActionType::MERGE_INSERT) {
			delete_op->AddInsert(action->op->Cast<DuckLakeInsert>());
		}
	}
	return merge_into;
}

} // namespace duckdb
