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

private:
	void InitializeNewDuckLake(DuckLakeTransaction &transaction, bool has_explicit_schema);
	void LoadExistingDuckLake(DuckLakeTransaction &transaction);
	//! Loads a DuckLake, retrying while another attach creates or migrates it, first_error is that of a lost creation
	void LoadExistingDuckLakeWithRetries(DuckLakeTransaction &transaction, ErrorData first_error = ErrorData());
	void AttachMetadata(DuckLakeTransaction &transaction);
	//! Fails when the database that has the name of the metadata catalog cannot be the metadata database
	void CheckMetadataCatalogName(DuckLakeTransaction &transaction);
	//! Whether this database, which has the name of the metadata catalog, can be the metadata database
	bool IsMetadataDatabase(DuckLakeTransaction &transaction, AttachedDatabase &database);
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
};

} // namespace duckdb
