#include "storage/ducklake_catalog_set.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

DuckLakeCatalogSet::DuckLakeCatalogSet() {
}
DuckLakeCatalogSet::DuckLakeCatalogSet(ducklake_entries_map_t catalog_entries_p)
    : catalog_entries(std::move(catalog_entries_p)) {
	for (auto &entry : catalog_entries) {
		RegisterSchema(entry.second->Cast<DuckLakeSchemaEntry>());
	}
}

void DuckLakeCatalogSet::RegisterSchema(DuckLakeSchemaEntry &schema_entry) {
	schema_entry.ScanSchemaTree([&](SchemaCatalogEntry &schema) {
		auto &current = schema.Cast<DuckLakeSchemaEntry>();
		if (auto parent = current.ParentDuckLakeSchema()) {
			current.SetParentSchema(*parent);
		}
		schema_entry_map.insert(make_pair(current.GetSchemaId(), reference<DuckLakeSchemaEntry>(current)));
	});
}

void DuckLakeCatalogSet::MoveEntriesTo(vector<unique_ptr<CatalogEntry>> &result) {
	for (auto &entry : catalog_entries) {
		result.push_back(std::move(entry.second));
	}
	catalog_entries.clear();
	schema_entry_map.clear();
	table_entry_map.clear();
	macro_entry_map.clear();
}

void DuckLakeCatalogSet::CreateEntry(unique_ptr<CatalogEntry> catalog_entry) {
	auto name = catalog_entry->name.GetIdentifierName();
	CreateEntry(name, std::move(catalog_entry));
}

void DuckLakeCatalogSet::CreateEntry(const string &key, unique_ptr<CatalogEntry> catalog_entry) {
	auto entry = catalog_entries.find(key);
	if (entry != catalog_entries.end()) {
		catalog_entry->SetChild(std::move(entry->second));
	}
	if (catalog_entry->type == CatalogType::SCHEMA_ENTRY) {
		auto &schema_entry = catalog_entry->Cast<DuckLakeSchemaEntry>();
		schema_entry_map.erase(schema_entry.GetSchemaId());
		schema_entry_map.insert(make_pair(schema_entry.GetSchemaId(), reference<DuckLakeSchemaEntry>(schema_entry)));
	}
	catalog_entries[key] = std::move(catalog_entry);
}

unique_ptr<CatalogEntry> DuckLakeCatalogSet::DropEntry(const string &key) {
	auto entry = catalog_entries.find(key);
	auto catalog_entry = std::move(entry->second);
	catalog_entries.erase(entry);
	if (catalog_entry->type == CatalogType::SCHEMA_ENTRY) {
		schema_entry_map.erase(catalog_entry->Cast<DuckLakeSchemaEntry>().GetSchemaId());
	}
	return catalog_entry;
}

optional_ptr<CatalogEntry> DuckLakeCatalogSet::GetEntry(const string &key) {
	auto entry = catalog_entries.find(key);
	if (entry == catalog_entries.end()) {
		return nullptr;
	}
	return entry->second.get();
}

vector<reference<CatalogEntry>> DuckLakeCatalogSet::FindEntries(const string &key) const {
	vector<reference<CatalogEntry>> result;
	for (auto &entry : FindSpellings(catalog_entries, key)) {
		result.push_back(*entry.get());
	}
	return result;
}

optional_ptr<CatalogEntry> DuckLakeCatalogSet::GetEntryById(SchemaIndex index) {
	auto entry = schema_entry_map.find(index);
	if (entry == schema_entry_map.end()) {
		return nullptr;
	}
	D_ASSERT(entry->second.get().type == CatalogType::SCHEMA_ENTRY);
	return entry->second.get();
}

void DuckLakeCatalogSet::SetTableBlocks(unique_ptr<DuckLakeTableBlocks> blocks) {
	table_blocks = std::move(blocks);
}

bool DuckLakeCatalogSet::HasTable(TableIndex index) const {
	return table_entry_map.find(index) != table_entry_map.end() ||
	       (table_blocks && table_blocks->FindTable(index).IsValid());
}

optional_ptr<CatalogEntry> DuckLakeCatalogSet::GetLoadedEntryById(TableIndex index) {
	auto position = table_blocks ? table_blocks->FindTable(index) : optional_idx();
	if (position.IsValid()) {
		return table_blocks->GetAnyEntry(position.GetIndex()).get();
	}
	return GetEntryOutsideBlocks(index);
}

optional_ptr<CatalogEntry> DuckLakeCatalogSet::GetEntryOutsideBlocks(TableIndex index) {
	auto entry = table_entry_map.find(index);
	if (entry == table_entry_map.end()) {
		return nullptr;
	}
	D_ASSERT(entry->second.get().type == CatalogType::TABLE_ENTRY ||
	         entry->second.get().type == CatalogType::VIEW_ENTRY);
	return entry->second.get();
}

optional_ptr<CatalogEntry> DuckLakeCatalogSet::GetEntryById(MacroIndex index) {
	auto entry = macro_entry_map.find(index);
	if (entry == macro_entry_map.end()) {
		return nullptr;
	}
	return entry->second.get();
}

void DuckLakeCatalogSet::AddEntry(DuckLakeSchemaEntry &schema, TableIndex id, unique_ptr<CatalogEntry> entry) {
	auto catalog_type = entry->type;
	table_entry_map.insert(make_pair(id, reference<CatalogEntry>(*entry)));
	schema.AddEntry(catalog_type, std::move(entry));
}

void DuckLakeCatalogSet::AddEntry(DuckLakeSchemaEntry &schema, MacroIndex id, unique_ptr<CatalogEntry> entry) {
	auto catalog_type = entry->type;
	macro_entry_map.insert(make_pair(id, reference<CatalogEntry>(*entry)));
	schema.AddEntry(catalog_type, std::move(entry));
}

static void NameIfReplaced(CatalogEntry &entry, idx_t id) {
	if (!entry.HasParent()) {
		return;
	}
	auto replaced_entry = entry.Parent().TakeChild();
	auto &schema = entry.ParentSchema().Cast<DuckLakeSchemaEntry>();
	entry.name = schema.NameAfterId(entry.type, entry.name, id);
	schema.GetCatalogSet(entry.type).CreateEntry(std::move(replaced_entry));
}

void DuckLakeCatalogSet::NameReplacedEntries() {
	for (auto &entry : table_entry_map) {
		NameIfReplaced(entry.second, entry.first.index);
	}
	for (auto &entry : macro_entry_map) {
		NameIfReplaced(entry.second, entry.first.index);
	}
	if (table_blocks) {
		for (auto &table : table_blocks->GetGivenNames()) {
			table_blocks->GetSchema(table.first).NameReplacedTable(table.first, table.second);
		}
	}
}

} // namespace duckdb
