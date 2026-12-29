//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_snapshot.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

//! The interval in which a state of the catalog was read, on the clock of the DuckLakeCatalog
struct DuckLakeReadTime {
	idx_t begin = 0;
	//! No two reads end at the same time
	idx_t end = 0;
};

//! What a commit found when it looked for the rows that a restore of the catalog left, see RemoveLostInlinedRows
struct DuckLakeSchemaVersionFloor {
	//! The lowest version when a commit raises the schema version
	idx_t schema_version = 0;
	//! The snapshot that the commit read, not set where the version of its row is not known
	optional_idx snapshot_id;
	//! A restore writes the row anew and gives it another version
	string row_version;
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
