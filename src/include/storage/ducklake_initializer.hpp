//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_initializer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/ducklake_catalog.hpp"
#include "common/ducklake_version.hpp"
#include "duckdb/common/prefetched_file_data.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/connection.hpp"

namespace duckdb {
class DuckLakeTransaction;
class DuckLakeMetadataManager;

class DuckLakeInitializer {
public:
	DuckLakeInitializer(ClientContext &context, DuckLakeCatalog &catalog, DuckLakeOptions &options);

public:
	void Initialize();
	//! Whether this database can be the metadata database of the DuckLake
	static bool IsMetadataDatabase(const DuckLakeCatalog &catalog, AttachedDatabase &database);

private:
	void InitializeNewDuckLake(DuckLakeTransaction &transaction, bool has_explicit_schema);
	void LoadExistingDuckLake(DuckLakeTransaction &transaction);
	//! Loads an existing DuckLake, retrying when another attach migrates it at the same time
	void LoadExistingDuckLakeWithRetries(DuckLakeTransaction &transaction);
	void AttachMetadata(DuckLakeTransaction &transaction);
	//! The header of the DuckDB file that the ATTACH of the metadata opens to write, empty if there is none
	PrefetchedFileData ReadMetadataFileHeader();
	//! Gives an outdated metadata file its new storage version, before a creation and behind a migration
	void RaiseMetadataFileVersion(DuckLakeTransaction &transaction);
	//! Fails when the database that has the name of the metadata catalog cannot be the metadata database
	void CheckMetadataCatalogName();
	void RestartMetadataTransaction(DuckLakeTransaction &transaction);
	bool DuckLakeIsInitialized(DuckLakeTransaction &transaction);
	void InitializeDataPath();
	//! Throws unless the attach may create or migrate the DuckLake, which an attach at a branch never does
	void VerifyCanChangeLayout() const;
	string GetAttachOptions();
	DuckLakeVersion ResolveTargetVersion(DuckLakeVersion catalog_version, const string &catalog_version_str);
	//! Sets the chain of the catalog when the attach names a branch other than main
	void ResolveAttachedChain(DuckLakeMetadataManager &metadata_manager);

private:
	ClientContext &context;
	DuckLakeCatalog &catalog;
	DuckLakeOptions &options;
	bool migrating = false;
	//! Whether creation, migration, or catalog reuse requires clearing the metadata cache.
	bool metadata_cache_stale = false;
	//! Whether the metadata file has an older storage version than the one it is attached with
	bool outdated_file = false;
};

} // namespace duckdb
