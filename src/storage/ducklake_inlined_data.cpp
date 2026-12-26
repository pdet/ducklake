#include "storage/ducklake_inlined_data.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>

namespace duckdb {

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::CreateCollection(ClientContext &context,
                                                                       vector<LogicalType> types) {
	// the buffer manager of the context ends with its connection
	return make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(*context.db), std::move(types));
}

idx_t DuckLakeInlinedData::Count() const {
	if (data) {
		return data->Count();
	}
	return external_row_count;
}

bool DuckLakeInlinedData::HasPreservedRowIds() const {
	return std::any_of(row_ids.begin(), row_ids.end(),
	                   [](int64_t row_id) { return !DuckLakeConstants::IsTransactionLocalRowId(row_id); });
}

} // namespace duckdb
