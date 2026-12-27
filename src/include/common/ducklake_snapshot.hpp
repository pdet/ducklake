//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_snapshot.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

//! The interval in which a state of the catalog was read, on the clock of the DuckLakeCatalog
struct DuckLakeReadTime {
	idx_t begin = 0;
	//! No two reads end at the same time
	idx_t end = 0;
};

struct DuckLakeSnapshot {
	DuckLakeSnapshot(idx_t snapshot_id, idx_t schema_version, idx_t next_catalog_id, idx_t next_file_id)
	    : snapshot_id(snapshot_id), schema_version(schema_version), next_catalog_id(next_catalog_id),
	      next_file_id(next_file_id) {
	}

	DuckLakeSnapshot()
	    : snapshot_id(DConstants::INVALID_INDEX), schema_version(DConstants::INVALID_INDEX),
	      next_catalog_id(DConstants::INVALID_INDEX), next_file_id(DConstants::INVALID_INDEX) {
	}

	idx_t snapshot_id;
	idx_t schema_version;
	idx_t next_catalog_id;
	idx_t next_file_id;
	//! The branch that owns snapshot_id, ids are numbered per branch
	idx_t branch_id = 0;

	void Serialize(Serializer &serializer) const;
	static DuckLakeSnapshot Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
