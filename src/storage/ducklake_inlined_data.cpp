#include "storage/ducklake_inlined_data.hpp"

#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <numeric>

namespace duckdb {

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::CreateCollection(ClientContext &context,
                                                                       vector<LogicalType> types) {
	// the buffer manager of the context ends with its connection
	return make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(*context.db), std::move(types));
}

void DuckLakeInlinedMeasure::Append(DataChunk &measured) {
	for (auto begin : measured.data[0].Values<int64_t>()) {
		auto begin_snapshot = NumericCast<idx_t>(begin.GetValueUnsafe());
		if (begin_snapshots.empty() || begin_snapshots.back() != begin_snapshot) {
			begin_snapshots.push_back(begin_snapshot);
		}
	}
	ended_versions = measured.GetValue(1, 0).GetValue<idx_t>();
}

vector<DuckLakeInlinedGap> DuckLakeInlinedMeasure::GetGaps(idx_t snapshot_id) {
	vector<DuckLakeInlinedGap> gaps;
	auto &begins = begin_snapshots;
	if (!begins.empty() && ended_versions < MAX_ENDED_VERSIONS) {
		return gaps;
	}
	std::sort(begins.begin(), begins.end());
	begins.erase(std::unique(begins.begin(), begins.end()), begins.end());
	// no live row begins between the newest one and the snapshot of the read either
	begins.push_back(snapshot_id + 1);
	// every later read pays for a condition, so it has to leave out a sixteenth of the snapshots
	auto min_length = (begins.back() - begins[0] + 15) / 16;
	for (idx_t i = 1; i < begins.size(); i++) {
		if (begins[i] - begins[i - 1] > min_length) {
			DuckLakeInlinedGap gap;
			gap.last_begin = begins[i - 1];
			gap.next_begin = begins[i];
			gaps.push_back(gap);
		}
	}
	static constexpr const idx_t MAX_INNER_GAPS = 4;
	if (gaps.size() > MAX_INNER_GAPS) {
		std::sort(gaps.begin(), gaps.end(), [](const DuckLakeInlinedGap &a, const DuckLakeInlinedGap &b) {
			return a.next_begin - a.last_begin.GetIndex() > b.next_begin - b.last_begin.GetIndex();
		});
		gaps.resize(MAX_INNER_GAPS);
	}
	DuckLakeInlinedGap oldest;
	oldest.next_begin = begins[0];
	gaps.push_back(oldest);
	return gaps;
}

idx_t DuckLakeInlinedData::Count() const {
	if (data) {
		return data->Count();
	}
	return external_row_count;
}

bool DuckLakeInlinedData::HasPreservedRowIds() const {
	return !row_ids.empty();
}

int64_t DuckLakeInlinedData::GetOutputRowId(idx_t position) const {
	if (HasPreservedRowIds()) {
		return row_ids[position];
	}
	return NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START + position);
}

void DuckLakeInlinedData::MergeRowIds(const DuckLakeInlinedData &new_data, idx_t new_data_count) {
	if (!new_data.HasPreservedRowIds() && !HasPreservedRowIds()) {
		return;
	}
	if (!HasPreservedRowIds()) {
		// if the existing data doesnt have preserved row ids, we assign them sequentially from
		// transaction local id
		idx_t existing_count = data->Count() - new_data_count;
		row_ids.reserve(existing_count + new_data.row_ids.size());
		row_ids.resize(existing_count);
		std::iota(row_ids.begin(), row_ids.end(),
		          NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START));
	}
	if (new_data.HasPreservedRowIds()) {
		// if this is already preserved we can just insert it
		row_ids.insert(row_ids.end(), new_data.row_ids.begin(), new_data.row_ids.end());
	} else {
		// new data doesnt preserve row_ids, we need to use the TRANSACTION_LOCAL_ROW_ID_START
		int64_t next_id = NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START);
		if (!row_ids.empty()) {
			// we only use max_id if it's guaranteed to be transactional (over next_id)
			auto max_id = *std::max_element(row_ids.begin(), row_ids.end());
			if (max_id >= next_id) {
				next_id = max_id + 1;
			}
		}
		auto new_start = row_ids.size();
		row_ids.resize(new_start + new_data_count);
		std::iota(row_ids.begin() + NumericCast<int64_t>(new_start), row_ids.end(), next_id);
	}
}

} // namespace duckdb
