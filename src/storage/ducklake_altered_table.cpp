#include "storage/ducklake_altered_table.hpp"

#include "common/ducklake_types.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "storage/ducklake_table_entry.hpp"

namespace duckdb {

namespace {

constexpr idx_t NO_COLUMN = DConstants::INVALID_INDEX;

//! What a side changes of a column by itself, with the values of its row that hold it
struct ColumnAttribute {
	const char *name;
	idx_t first_value;
	idx_t value_count;
};
constexpr idx_t NAME = 0;
constexpr idx_t TYPE = 1;
constexpr idx_t NOT_NULL = 3;
constexpr ColumnAttribute COLUMN_ATTRIBUTES[] = {
    {"name", 0, 1}, {"type", 1, 2}, {"default", 3, 3}, {"NOT NULL constraint", 6, 1}};
constexpr idx_t COLUMN_ATTRIBUTE_COUNT = 4;

using Version = optional_ptr<const DuckLakePartVersion>;

idx_t IdOrNone(optional_idx id) {
	return id.IsValid() ? id.GetIndex() : NO_COLUMN;
}

Value ValueOf(Version version, idx_t value) {
	return version ? version->values[value] : Value();
}

//! Whether two versions have the same value of an attribute, a comment or a key that is not there has none
bool SameAttribute(Version left, Version right, idx_t attribute) {
	auto &values = COLUMN_ATTRIBUTES[attribute];
	// the value that rows from before a column read goes with its type
	idx_t count = attribute == TYPE ? 1 : values.value_count;
	for (idx_t i = values.first_value; i < values.first_value + count; i++) {
		if (!Value::NotDistinctFrom(ValueOf(left, i), ValueOf(right, i))) {
			return false;
		}
	}
	return true;
}

Identifier NameOf(Version version) {
	return Identifier(version->values[NAME].ToString());
}

const Value &TypeOf(Version version) {
	return version->values[TYPE];
}

string TypeName(const Value &type) {
	return DuckLakeTypes::FromString(type.ToString()).ToString();
}

//! Whether a column can hold the values of one type in another one, the fields of a nested one have rows of their own
bool HoldsType(const DuckLakeTablePart &column, const Value &type, const Value &other) {
	if (type == other) {
		return true;
	}
	auto source = DuckLakeTypes::FromString(other.ToString());
	auto target = DuckLakeTypes::FromString(type.ToString());
	return DuckLakeTableEntry::TypePromotionIsAllowed(source, target) &&
	       !(column.in_map_key && DuckLakeTableEntry::PromotionCanMergeValues(source, target));
}

bool HoldsType(const DuckLakeTablePart &column, Version version, Version other) {
	return HoldsType(column, TypeOf(version), TypeOf(other));
}

bool IsNotNull(Version version) {
	return version && !ValueOf(version, COLUMN_ATTRIBUTES[NOT_NULL].first_value).GetValue<bool>();
}

//! What a column that main does not have shows in place of a NOT NULL that stays out
Version WithoutNotNull() {
	static const DuckLakePartVersion NULLABLE = []() {
		DuckLakePartVersion version;
		version.values.resize(COLUMN_ATTRIBUTES[NOT_NULL].first_value);
		version.values.push_back(Value::INTEGER(1));
		return version;
	}();
	return &NULLABLE;
}

//! Whether a key can take no values or other ones of a column whose type is not the one it was made for
bool MovesWithType(const DuckLakeKeyColumn &taken, bool other_key, Version made_for, Version shown) {
	if (SameAttribute(made_for, shown, TYPE)) {
		return false;
	}
	// the side that gave the type does not have the expression, which may not take it
	if (other_key && taken.in_expression) {
		return true;
	}
	auto &transforms = taken.transforms;
	return std::any_of(transforms.begin(), transforms.end(), [&](const DuckLakeTransform &transform) {
		return transform.type == DuckLakeTransformType::BUCKET
		           ? DuckLakePartitionUtils::BucketChangesWithType(
		                 DuckLakeTypes::FromString(TypeOf(made_for).ToString()),
		                 DuckLakeTypes::FromString(TypeOf(shown).ToString()))
		           : other_key && transform.type != DuckLakeTransformType::IDENTITY;
	});
}

const char *SideName(bool main) {
	return main ? "main" : "the branch";
}

} // namespace

bool DuckLakeTablePart::IsColumn() const {
	return kind == "column";
}

bool DuckLakeTablePart::IsKey() const {
	return kind == "partition" || kind == "sort";
}

idx_t DuckLakeTablePart::AttributeCount() const {
	return IsColumn() ? COLUMN_ATTRIBUTE_COUNT : 1;
}

optional_idx DuckLakeTablePart::DroppedAt() const {
	auto last = own_events.rbegin();
	return last == own_events.rend() || last->second ? optional_idx() : optional_idx(last->first);
}

optional_ptr<const DuckLakePartVersion> DuckLakeTablePart::OwnAt(idx_t snapshot_id) const {
	auto event = own_events.upper_bound(snapshot_id);
	if (event == own_events.begin()) {
		return at_fork.get();
	}
	--event;
	return event->second ? &own_versions.at(event->first) : nullptr;
}

bool DuckLakeTablePart::WrittenByMain() const {
	if (!at_fork || !on_main) {
		return at_fork || on_main;
	}
	return at_fork->branch_id != on_main->branch_id || at_fork->begin_snapshot != on_main->begin_snapshot;
}

bool DuckLakeTablePart::ChangedByMain(idx_t attribute) const {
	return !SameAttribute(at_fork.get(), on_main.get(), attribute);
}

bool DuckLakeTablePart::ChangedByBranch(idx_t attribute, idx_t snapshot_id) const {
	auto changed = own_changes.find(attribute);
	return changed != own_changes.end() && changed->second <= snapshot_id;
}

bool DuckLakeTablePart::ChangedAlike(idx_t attribute) const {
	return ChangedByMain(attribute) && ChangedByBranch(attribute) &&
	       SameAttribute(on_main.get(), OwnAt(NumericLimits<idx_t>::Maximum()), attribute);
}

const DuckLakePartVersion &DuckLakeTablePart::AnyVersion() const {
	auto version = at_fork ? at_fork.get() : on_main.get();
	return version ? *version : own_versions.begin()->second;
}

void DuckLakeAlteredTable::AddRow(const QueryResultRow &row, idx_t source) {
	bool at_fork = row.GetValue<bool>(12);
	bool on_main = row.GetValue<bool>(13);
	bool of_branch = row.GetValue<bool>(14);
	auto ended_at = OptIdx(row, 15);
	auto begin_snapshot = AsIdx(row, 17);
	if (!at_fork && !on_main && !of_branch) {
		return;
	}
	DuckLakeTablePart part;
	part.kind = row.GetValue<string>(1);
	if (ended_at.IsValid() && ended_at.GetIndex() == begin_snapshot) {
		// no snapshot shows a row that its own commit ended, a file of that commit can hold the type it gave
		if (part.IsColumn()) {
			passing_types[AsIdx(row, 2)].push_back(row.GetBaseValue(6));
		}
		return;
	}
	bool is_comment = !part.IsColumn() && !part.IsKey();
	if (is_comment) {
		part.key = row.GetValue<string>(5);
	}
	if (!part.IsKey()) {
		part.column_id = OptIdx(row, 2);
	}
	if (part.IsColumn()) {
		part.parent = OptIdx(row, 3);
	}
	vector<string> name {part.kind, to_string(IdOrNone(part.column_id)), part.key};
	auto place = part_places.emplace(std::move(name), parts.size());
	if (place.second) {
		parts.push_back(std::move(part));
	}
	auto &stored = parts[place.first->second];

	DuckLakePartVersion version;
	// the rows of the commits that a reset kept move with those of the branch
	version.branch_id = of_branch ? source : AsIdx(row, 16);
	version.begin_snapshot = begin_snapshot;
	version.key_id = stored.IsKey() ? AsIdx(row, 2) : 0;
	if (stored.IsColumn()) {
		for (idx_t i = 5; i < 12; i++) {
			version.values.push_back(row.GetBaseValue(i));
		}
	} else if (is_comment) {
		version.values.push_back(row.GetBaseValue(8));
	}
	if (ended_at.IsValid()) {
		stored.own_ends[{version.key_id, version.branch_id, begin_snapshot}] = ended_at.GetIndex();
	}
	// a key has one row for each of its fields
	auto add_version = [&](unique_ptr<DuckLakePartVersion> &held) {
		if (!held) {
			held = make_uniq<DuckLakePartVersion>(version);
		}
		return held.get();
	};
	auto add_field = [&](DuckLakePartVersion &added) {
		if (!stored.IsKey() || row.IsNull(4)) {
			return;
		}
		vector<string> texts;
		for (idx_t i = 5; i < 8; i++) {
			texts.push_back(row.IsNull(i) ? string() : row.GetValue<string>(i));
		}
		added.fields[AsIdx(row, 4)] = make_pair(OptIdx(row, 3), std::move(texts));
	};
	if (at_fork) {
		add_field(*add_version(stored.at_fork));
	}
	if (on_main) {
		add_field(*add_version(stored.on_main));
	}
	if (of_branch) {
		add_field(stored.own_versions.emplace(begin_snapshot, version).first->second);
	}
}

void DuckLakeAlteredTable::ResolveKey(DuckLakePartVersion &version,
                                      const std::function<Version(const DuckLakeTablePart &)> &column_at) {
	identifier_map_t<idx_t> names;
	for (auto &entry : columns) {
		auto &column = parts[entry.second];
		auto named = column.parent.IsValid() ? nullptr : column_at(column);
		if (named) {
			names[NameOf(named)] = entry.first;
		}
	}
	string value;
	for (auto &field : version.fields) {
		auto &column_id = field.second.first;
		auto texts = field.second.second;
		if (column_id.IsValid()) {
			auto &taken = version.key_columns[column_id.GetIndex()];
			auto transform = DuckLakePartitionUtils::ParseTransform(texts[0]);
			taken.in_bucket = taken.in_bucket || transform.type == DuckLakeTransformType::BUCKET;
			taken.transforms.push_back(transform);
			value += to_string(column_id.GetIndex()) + " ";
		} else {
			// the expression of a sort key names columns by their names, which a rename writes into it anew
			auto expression = Parser::GetBuiltinParser().ParseSingleExpression(texts[0]);
			bool is_column = expression->GetExpressionType() == ExpressionType::COLUMN_REF;
			ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
			    *expression, [&](ColumnRefExpression &colref) {
				    auto named = names.find(colref.GetColumnName());
				    if (named != names.end()) {
					    auto &taken = version.key_columns[named->second];
					    taken.in_expression = taken.in_expression || !is_column;
					    colref.ColumnNamesMutable().back() = Identifier("#" + to_string(named->second));
				    }
			    });
			texts[0] = expression->ToString();
		}
		value += StringUtil::Join(texts, " ") + "\n";
	}
	// a key without fields is none
	version.values = {value.empty() ? Value() : Value(value)};
}

void DuckLakeAlteredTable::Finish(optional_idx dropped_at, map<idx_t, DuckLakeTableWrites> writes,
                                  map<idx_t, string> null_places_p) {
	own_writes = std::move(writes);
	null_places = std::move(null_places_p);
	for (idx_t i = 0; i < parts.size(); i++) {
		auto &part = parts[i];
		if (part.IsColumn()) {
			columns.emplace(part.column_id.GetIndex(), i);
		}
		below[IdOrNone(part.IsColumn() ? part.parent : part.column_id)].push_back(i);
		for (auto &end : part.own_ends) {
			if (dropped_at != optional_idx(end.second)) {
				part.own_events[end.second] = false;
			}
		}
		for (auto &version : part.own_versions) {
			part.own_events[version.first] = true;
		}
		for (auto &event : part.own_events) {
			own_snapshots.insert(event.first);
		}
	}
	for (auto &entry : columns) {
		auto &column = parts[entry.second];
		if (column.parent.IsValid()) {
			auto &parent = parts[columns.at(column.parent.GetIndex())];
			bool of_map = parent.AnyVersion().values[TYPE].ToString() == "map";
			column.in_map_key = parent.in_map_key || (of_map && column.AnyVersion().values[NAME].ToString() == "key");
		}
	}
	for (auto &part : parts) {
		if (part.IsKey()) {
			if (part.at_fork) {
				ResolveKey(*part.at_fork,
				           [](const DuckLakeTablePart &column) -> Version { return column.at_fork.get(); });
			}
			if (part.on_main) {
				ResolveKey(*part.on_main,
				           [](const DuckLakeTablePart &column) -> Version { return column.on_main.get(); });
			}
			for (auto &version : part.own_versions) {
				ResolveKey(version.second,
				           [&](const DuckLakeTablePart &column) -> Version { return column.OwnAt(version.first); });
			}
		}
		for (auto &event : part.own_events) {
			auto version = part.OwnAt(event.first);
			for (idx_t attribute = 0; attribute < part.AttributeCount(); attribute++) {
				if (!SameAttribute(part.at_fork.get(), version, attribute)) {
					part.own_changes.emplace(attribute, event.first);
				}
			}
		}
	}
	for (auto &entry : columns) {
		auto &column = parts[entry.second];
		auto note_name = [&](const DuckLakePartVersion &version) {
			shared_names[make_pair(IdOrNone(column.parent), NameOf(&version))].insert(entry.second);
		};
		if (column.on_main) {
			note_name(*column.on_main);
		}
		for (auto &version : column.own_versions) {
			note_name(version.second);
		}
	}
	for (auto name = shared_names.begin(); name != shared_names.end();) {
		name = name->second.size() == 1 ? shared_names.erase(name) : std::next(name);
	}
}

optional_ptr<const DuckLakePartVersion> DuckLakeAlteredTable::ShownAt(idx_t index, idx_t attribute, idx_t snapshot_id,
                                                                      const Settlement &settlement) const {
	auto &part = parts[index];
	auto &settled = settlement.parts[index];
	if (settled.gone_at.IsValid() && snapshot_id >= settled.gone_at.GetIndex()) {
		// the branch can have written a key behind the one of main
		auto written = part.IsKey() ? part.OwnAt(snapshot_id) : Version();
		return written && written->begin_snapshot >= settled.gone_at.GetIndex() ? written : Version();
	}
	Version main = part.on_main.get();
	auto first = part.own_events.begin();
	if (settled.left_out || first == part.own_events.end() || first->first > snapshot_id) {
		return main;
	}
	auto own = part.OwnAt(snapshot_id);
	bool one_side = part.IsColumn() && (!own || !main);
	bool of_main = settled.main_attributes.find(attribute) != settled.main_attributes.end();
	if (one_side && own && of_main) {
		return WithoutNotNull();
	}
	if (one_side || (!part.WrittenByMain() && settled.main_attributes.empty())) {
		return own;
	}
	if (of_main || !part.ChangedByBranch(attribute, snapshot_id)) {
		return main;
	}
	if (!part.IsColumn() || attribute != TYPE || HoldsType(part, own, main)) {
		return own;
	}
	if (HoldsType(part, main, own)) {
		return main;
	}
	// ahead of its last type the branch can have one that does not hold the values of main
	auto later = std::find_if(
	    part.own_versions.upper_bound(snapshot_id), part.own_versions.end(),
	    [&](const pair<const idx_t, DuckLakePartVersion> &version) { return HoldsType(part, &version.second, main); });
	return later == part.own_versions.end() ? own : &later->second;
}

string DuckLakeAlteredTable::Describe(idx_t index) const {
	auto &part = parts[index];
	if (part.IsKey()) {
		return StringUtil::Format("the %s key", part.kind);
	}
	string path;
	for (auto id = part.column_id; id.IsValid(); id = parts[columns.at(id.GetIndex())].parent) {
		auto &column = parts[columns.at(id.GetIndex())];
		auto name = NameOf(&column.AnyVersion()).GetIdentifierName();
		path = path.empty() ? name : name + "." + path;
	}
	auto column = path.empty() ? string("the table") : "column \"" + path + "\"";
	return part.IsColumn() ? column : "the comment of " + column;
}

const vector<idx_t> &DuckLakeAlteredTable::PartsBelow(idx_t index) const {
	static const vector<idx_t> NONE;
	auto &part = parts[index];
	auto held = part.IsColumn() ? below.find(part.column_id.GetIndex()) : below.end();
	return held == below.end() ? NONE : held->second;
}

void DuckLakeAlteredTable::LeaveOut(idx_t index, Settlement &result) const {
	auto &settled = result.parts[index];
	settled.left_out = true;
	settled.gone_at = optional_idx();
	for (auto &part : PartsBelow(index)) {
		LeaveOut(part, result);
	}
}

void DuckLakeAlteredTable::EndAt(idx_t index, idx_t snapshot_id, Settlement &result) const {
	result.parts[index].gone_at = snapshot_id;
	for (auto &part : PartsBelow(index)) {
		EndAt(part, snapshot_id, result);
	}
}

bool DuckLakeAlteredTable::Touched(idx_t index, bool by_main) const {
	auto &part = parts[index];
	for (idx_t attribute = 0; attribute < part.AttributeCount(); attribute++) {
		if (by_main ? part.ChangedByMain(attribute) : part.ChangedByBranch(attribute)) {
			return true;
		}
	}
	auto &held = PartsBelow(index);
	return std::any_of(held.begin(), held.end(), [&](idx_t place) { return Touched(place, by_main); });
}

string DuckLakeAlteredTable::SettleColumn(idx_t index, DuckLakeMergeAnswer answer, Settlement &result) const {
	auto &column = parts[index];
	auto &settled = result.parts[index];
	if (settled.left_out || !column.at_fork) {
		// it goes with the column that holds it, or one side made it
		return string();
	}
	bool prefers_main = answer == DuckLakeMergeAnswer::PREFER_MAIN;
	auto dropped_at = column.DroppedAt();
	auto narrower_type = [&](Version kept, Version other) {
		return StringUtil::Format("%s gave %s the type %s, which cannot hold the %s that %s gave it",
		                          SideName(prefers_main), Describe(index), TypeName(TypeOf(kept)),
		                          TypeName(TypeOf(other)), SideName(!prefers_main));
	};
	if (!column.on_main) {
		if (!prefers_main && !dropped_at.IsValid() && Touched(index, false)) {
			return "main dropped " + Describe(index) + ", which the branch changed";
		}
		LeaveOut(index, result);
		return string();
	}
	if (dropped_at.IsValid()) {
		bool contested = Touched(index, true);
		if (contested && answer == DuckLakeMergeAnswer::BOTH) {
			return "the branch dropped " + Describe(index) + ", which main changed";
		}
		if (contested && prefers_main) {
			LeaveOut(index, result);
			return string();
		}
		// the snapshots ahead of the drop hold the rows of main as well
		Version last = column.OwnAt(dropped_at.GetIndex() - 1);
		if (last && !HoldsType(column, last, column.on_main.get()) && !HoldsType(column, column.on_main.get(), last)) {
			return narrower_type(last, column.on_main.get());
		}
		EndAt(index, dropped_at.GetIndex(), result);
		return string();
	}
	Version main = column.on_main.get();
	Version own = column.OwnAt(NumericLimits<idx_t>::Maximum());
	for (idx_t attribute = 0; attribute < COLUMN_ATTRIBUTE_COUNT; attribute++) {
		if (!column.ChangedByMain(attribute) || !column.ChangedByBranch(attribute)) {
			continue;
		}
		bool same = SameAttribute(main, own, attribute);
		if (!same && answer == DuckLakeMergeAnswer::BOTH) {
			return StringUtil::Format("main and the branch both changed the %s of %s",
			                          COLUMN_ATTRIBUTES[attribute].name, Describe(index));
		}
		auto kept = prefers_main ? main : own;
		auto other = prefers_main ? own : main;
		if (!same && attribute == TYPE && !HoldsType(column, kept, other)) {
			return narrower_type(kept, other);
		}
		if (same || prefers_main) {
			settled.main_attributes.insert(attribute);
		}
	}
	return string();
}

string DuckLakeAlteredTable::SettleWhole(idx_t index, DuckLakeMergeAnswer answer, Settlement &result) const {
	auto &part = parts[index];
	if (!part.ChangedByMain(0) || !part.ChangedByBranch(0)) {
		return string();
	}
	bool same = part.ChangedAlike(0);
	if (!same && answer == DuckLakeMergeAnswer::BOTH) {
		return "main and the branch both changed " + Describe(index);
	}
	result.parts[index].left_out = same || answer == DuckLakeMergeAnswer::PREFER_MAIN;
	return string();
}

string DuckLakeAlteredTable::SettleNames(DuckLakeMergeAnswer answer, Settlement &result, bool &settled) const {
	for (auto &shared : shared_names) {
		auto &name = shared.first.second;
		for (auto &snapshot_id : own_snapshots) {
			// each side by itself gives a name to one column at a time
			optional_idx main_index;
			optional_idx own_index;
			for (auto &index : shared.second) {
				auto shown = ShownAt(index, NAME, snapshot_id, result);
				if (shown && NameOf(shown) == name) {
					(shown.get() == parts[index].on_main.get() ? main_index : own_index) = index;
				}
			}
			if (!main_index.IsValid() || !own_index.IsValid()) {
				continue;
			}
			auto of_main = main_index.GetIndex();
			auto of_branch = own_index.GetIndex();
			if (answer == DuckLakeMergeAnswer::PREFER_MAIN) {
				if (parts[of_branch].on_main) {
					result.parts[of_branch].main_attributes.insert(NAME);
				} else {
					LeaveOut(of_branch, result);
				}
				settled = false;
				continue;
			}
			auto parent = shared.first.first;
			auto field = parent == NO_COLUMN ? "a column" : "a field of " + Describe(columns.at(parent));
			auto of_both = NameOf(ShownAt(of_main, NAME, snapshot_id, result));
			auto reason = StringUtil::Format("main and the branch both gave %s the name \"%s\"", field,
			                                 of_both.GetIdentifierName());
			if (answer == DuckLakeMergeAnswer::BOTH) {
				return reason;
			}
			if (parts[of_main].at_fork) {
				return reason + ", main to " + Describe(of_main);
			}
			// the column of main goes for good, or with the one that holds it
			auto gone_at = result.parts[of_main].gone_at;
			auto last = gone_at.IsValid() ? gone_at.GetIndex() - 1 : NumericLimits<idx_t>::Maximum();
			auto kept = ShownAt(of_branch, NAME, last, result);
			if (!kept || !(NameOf(kept) == name)) {
				return reason + ", which the branch gave up again";
			}
			EndAt(of_main, snapshot_id, result);
			settled = false;
		}
	}
	return string();
}

optional_idx DuckLakeAlteredTable::FindMoved(idx_t index, idx_t key_index, const DuckLakeKeyColumn &taken,
                                             idx_t snapshot_id, const Settlement &result) const {
	auto &column = parts[index];
	auto &key = parts[key_index];
	bool main_key = ShownAt(key_index, 0, snapshot_id, result).get() == key.on_main.get();
	Version made_for = main_key ? column.on_main.get() : column.OwnAt(snapshot_id);
	auto shown = ShownAt(index, NAME, snapshot_id, result);
	bool hashed_field = taken.in_bucket && column.parent.IsValid();
	if (!made_for) {
		// the other side added the field
		return hashed_field && shown ? index : optional_idx();
	}
	// a side that changed a column under another key has not seen that this one takes it
	bool other_key = !SameAttribute(key.OwnAt(snapshot_id), key.on_main.get(), 0);
	auto shown_type = ShownAt(index, TYPE, snapshot_id, result);
	bool moved = !shown;
	if (shown && hashed_field) {
		moved = !SameAttribute(made_for, shown, NAME) || !SameAttribute(made_for, shown_type, TYPE);
	} else if (shown) {
		// a partition key names its columns by id
		bool renamed = key.kind == "sort" && !(NameOf(shown) == NameOf(made_for));
		moved = renamed || MovesWithType(taken, other_key, made_for, shown_type);
	}
	if (moved) {
		return index;
	}
	for (auto &part : PartsBelow(index)) {
		if ((taken.in_bucket || (taken.in_expression && other_key)) && parts[part].IsColumn()) {
			auto moved = FindMoved(part, key_index, taken, snapshot_id, result);
			if (moved.IsValid()) {
				return moved;
			}
		}
	}
	return optional_idx();
}

string DuckLakeAlteredTable::SettleKeys(DuckLakeMergeAnswer answer, Settlement &result, bool &settled) const {
	for (idx_t index = 0; index < parts.size(); index++) {
		auto &part = parts[index];
		if (!part.IsKey()) {
			continue;
		}
		bool alike = part.ChangedAlike(0);
		for (auto &snapshot_id : own_snapshots) {
			auto key = ShownAt(index, 0, snapshot_id, result);
			if (!key) {
				continue;
			}
			bool main_key = key.get() == part.on_main.get();
			for (auto &named : key->key_columns) {
				auto moved = FindMoved(columns.at(named.first), index, named.second, snapshot_id, result);
				if (!moved.IsValid()) {
					continue;
				}
				auto &settled_key = result.parts[index];
				// a key that both sides set goes on as the branch writes it with the change of the column or behind it
				bool written = part.own_events.lower_bound(snapshot_id) != part.own_events.end();
				if (main_key && (alike ? written : answer == DuckLakeMergeAnswer::PREFER_BRANCH)) {
					settled_key.gone_at = snapshot_id;
					settled = false;
					return string();
				}
				auto column_index = moved.GetIndex();
				auto &column = parts[column_index];
				auto shown = ShownAt(column_index, NAME, snapshot_id, result);
				bool renamed = shown && column.on_main && !SameAttribute(shown, column.on_main.get(), NAME);
				bool gives_way = main_key ? (!shown || !column.on_main || renamed) : !alike;
				if (answer != DuckLakeMergeAnswer::PREFER_MAIN || !gives_way) {
					// a field changes the column that a bucket hashes
					bool hashed_field = named.second.in_bucket && column.parent.IsValid();
					auto described = hashed_field ? columns.at(named.first) : column_index;
					auto change = shown || hashed_field ? "changed" : column.at_fork ? "dropped" : "took the name of";
					return StringUtil::Format("%s %s %s, which the new %s key of %s names", SideName(!main_key), change,
					                          Describe(described), part.kind, SideName(main_key));
				}
				if (!main_key) {
					settled_key.left_out = true;
				} else if (renamed) {
					result.parts[column_index].main_attributes.insert(NAME);
				} else {
					LeaveOut(column_index, result);
				}
				settled = false;
				return string();
			}
		}
	}
	return string();
}

string DuckLakeAlteredTable::SettleNotNull(DuckLakeMergeAnswer answer, Settlement &result) const {
	for (auto &entry : null_places) {
		auto index = columns.at(entry.first);
		if (answer == DuckLakeMergeAnswer::PREFER_MAIN) {
			result.parts[index].main_attributes.insert(NOT_NULL);
			continue;
		}
		for (auto &snapshot_id : own_snapshots) {
			if (IsNotNull(ShownAt(index, NOT_NULL, snapshot_id, result))) {
				return "the branch set NOT NULL on a column of it, and " + entry.second;
			}
		}
	}
	return string();
}

string DuckLakeAlteredTable::FindEmptyParent(const Settlement &result) const {
	for (auto &entry : below) {
		auto &held = entry.second;
		// each side by itself leaves a column to the table and a field to a column that has some
		bool missing_on_main = std::any_of(held.begin(), held.end(),
		                                   [&](idx_t part) { return parts[part].IsColumn() && !parts[part].on_main; });
		if (!missing_on_main) {
			continue;
		}
		for (auto &snapshot_id : own_snapshots) {
			if (std::any_of(held.begin(), held.end(), [&](idx_t part) {
				    return parts[part].IsColumn() && ShownAt(part, NAME, snapshot_id, result);
			    })) {
				continue;
			}
			if (entry.first == NO_COLUMN) {
				return "main and the branch together dropped every column the table had";
			}
			auto parent = columns.at(entry.first);
			if (ShownAt(parent, NAME, snapshot_id, result)) {
				return "main and the branch together dropped every field that " + Describe(parent) + " had";
			}
		}
	}
	return string();
}

optional_idx DuckLakeAlteredTable::RewrittenSince(idx_t snapshot_id) const {
	bool inlined = false;
	for (auto &entry : own_writes) {
		auto &writes = entry.second;
		bool updated = writes.deleted && (writes.inserted || writes.inserted_inlined);
		if (entry.first >= snapshot_id && (updated || writes.compacted || (writes.flushed && inlined))) {
			return entry.first;
		}
		if (entry.first <= snapshot_id) {
			inlined = !writes.flushed && (inlined || writes.inserted_inlined);
		}
	}
	return optional_idx();
}

string DuckLakeAlteredTable::FindLostValues(const Settlement &result) const {
	for (auto &entry : columns) {
		auto &column = parts[entry.second];
		auto dropped_at = column.DroppedAt();
		if (!result.parts[entry.second].left_out || !column.on_main || !dropped_at.IsValid()) {
			continue;
		}
		vector<Value> types;
		for (auto &version : column.own_versions) {
			types.push_back(TypeOf(&version.second));
		}
		auto passing = passing_types.find(entry.first);
		if (passing != passing_types.end()) {
			types.insert(types.end(), passing->second.begin(), passing->second.end());
		}
		auto &main_type = TypeOf(column.on_main.get());
		for (auto &type : types) {
			if (!HoldsType(column, main_type, type)) {
				return StringUtil::Format(
				    "main has %s with the type %s, which cannot hold the %s that the branch gave it",
				    Describe(entry.second), TypeName(main_type), TypeName(type));
			}
		}
		auto writes = own_writes.find(dropped_at.GetIndex());
		if (writes != own_writes.end() && writes->second.inserted_inlined) {
			// a transaction inlines its rows at the commit, with the columns that are left then
			return StringUtil::Format("snapshot %d of the branch dropped %s and inlined rows without it",
			                          dropped_at.GetIndex(), Describe(entry.second));
		}
		auto rewritten = RewrittenSince(dropped_at.GetIndex());
		if (rewritten.IsValid()) {
			return StringUtil::Format(
			    "snapshot %d of the branch dropped %s, and snapshot %d wrote rows again without it",
			    dropped_at.GetIndex(), Describe(entry.second), rewritten.GetIndex());
		}
	}
	return string();
}

string DuckLakeAlteredTable::FindLostBounds(Settlement &result, bool rebase) const {
	for (auto &entry : columns) {
		auto main = parts[entry.second].on_main.get();
		if (!main || !parts[entry.second].ChangedByMain(TYPE)) {
			continue;
		}
		auto main_type = DuckLakeTypes::FromString(TypeOf(main).ToString());
		for (auto &snapshot_id : own_snapshots) {
			auto shown = ShownAt(entry.second, TYPE, snapshot_id, result);
			if (!shown || !DuckLakeTableEntry::PromotionRewritesBounds(
			                  main_type, DuckLakeTypes::FromString(TypeOf(shown).ToString()))) {
				continue;
			}
			if (rebase) {
				// main goes on with its type, and with files whose bounds are those of its type
				return StringUtil::Format("main gave %s the type %s, which a branch cannot change to %s yet",
				                          Describe(entry.second), TypeName(TypeOf(main)), TypeName(TypeOf(shown)));
			}
			result.lost_bounds.insert(FieldIndex(entry.first));
			break;
		}
	}
	return string();
}

map<idx_t, idx_t> DuckLakeAlteredTable::FindNotNull(const Settlement &settlement) const {
	map<idx_t, idx_t> result;
	for (auto &entry : columns) {
		auto &column = parts[entry.second];
		auto main = column.on_main.get();
		// where a NOT NULL of the fork shows, the branch had it as well and held its rows against it
		if (!IsNotNull(main) || (IsNotNull(column.at_fork.get()) && !settlement.parts[entry.second].left_out)) {
			continue;
		}
		// rows behind the drop of a column read the default it was added with
		auto dropped_at = column.DroppedAt();
		bool has_default = !main->values[2].IsNull();
		auto until = has_default && dropped_at.IsValid() ? dropped_at.GetIndex() : NumericLimits<idx_t>::Maximum();
		for (auto snapshot_id = own_snapshots.rbegin(); snapshot_id != own_snapshots.rend(); snapshot_id++) {
			if (ShownAt(entry.second, NOT_NULL, *snapshot_id, settlement).get() == main) {
				break;
			}
			until = MinValue(until, *snapshot_id - 1);
		}
		result[entry.first] = until;
	}
	return result;
}

DuckLakeTableSettlement DuckLakeAlteredTable::Settle(DuckLakeMergeAnswer answer, bool rebase) const {
	DuckLakeTableSettlement result;
	result.parts.resize(parts.size());
	auto &obstacle = result.obstacle;
	// a column has a higher id than the one that holds it
	for (auto &entry : columns) {
		obstacle = SettleColumn(entry.second, answer, result);
		if (!obstacle.empty()) {
			return result;
		}
	}
	for (idx_t i = 0; i < parts.size() && obstacle.empty(); i++) {
		if (!parts[i].IsColumn()) {
			obstacle = SettleWhole(i, answer, result);
		}
	}
	// what gives way to a name or to a key can leave another name free or taken
	for (bool settled = false; !settled && obstacle.empty();) {
		settled = true;
		obstacle = SettleNames(answer, result, settled);
		if (settled && obstacle.empty()) {
			obstacle = SettleKeys(answer, result, settled);
		}
	}
	if (obstacle.empty()) {
		obstacle = SettleNotNull(answer, result);
	}
	if (obstacle.empty()) {
		obstacle = FindEmptyParent(result);
	}
	if (obstacle.empty()) {
		obstacle = FindLostValues(result);
	}
	if (obstacle.empty()) {
		obstacle = FindLostBounds(result, rebase);
	}
	if (obstacle.empty()) {
		result.not_null_until = FindNotNull(result);
	}
	return result;
}

DuckLakeColumnInfo DuckLakeAlteredTable::ColumnAt(idx_t index, idx_t snapshot_id, const Settlement &settlement) const {
	auto type = ShownAt(index, TYPE, snapshot_id, settlement);
	DuckLakeColumnInfo result;
	result.id = FieldIndex(parts[index].column_id.GetIndex());
	result.name = NameOf(ShownAt(index, NAME, snapshot_id, settlement));
	result.type = TypeOf(type).ToString();
	result.initial_default = ValueOf(type, 2);
	for (auto &field : PartsBelow(index)) {
		if (parts[field].IsColumn() && ShownAt(field, NAME, snapshot_id, settlement)) {
			result.children.push_back(ColumnAt(field, snapshot_id, settlement));
		}
	}
	return result;
}

bool DuckLakeAlteredTable::KeepsType(idx_t index, idx_t snapshot_id, const Settlement &settlement) const {
	auto own = parts[index].OwnAt(snapshot_id);
	if (!SameAttribute(own, ShownAt(index, TYPE, snapshot_id, settlement), TYPE)) {
		return false;
	}
	auto &held = PartsBelow(index);
	return std::all_of(held.begin(), held.end(), [&](idx_t field) {
		return !parts[field].IsColumn() ||
		       (SameAttribute(parts[field].OwnAt(snapshot_id), ShownAt(field, NAME, snapshot_id, settlement), NAME) &&
		        KeepsType(field, snapshot_id, settlement));
	});
}

map<idx_t, DuckLakeMergedColumns>
DuckLakeAlteredTable::ChangedColumns(const DuckLakeTableSettlement &settlement) const {
	map<idx_t, DuckLakeMergedColumns> result;
	for (auto &entry : columns) {
		for (auto &event : parts[entry.second].own_events) {
			result.emplace(event.first, DuckLakeMergedColumns());
		}
	}
	for (auto &change : result) {
		auto snapshot_id = change.first;
		auto &changed = change.second;
		bool as_at_fork = std::all_of(columns.begin(), columns.end(), [&](const pair<const idx_t, idx_t> &entry) {
			auto &column = parts[entry.second];
			auto own = column.OwnAt(snapshot_id);
			return SameAttribute(own, column.at_fork.get(), NAME) && SameAttribute(own, column.at_fork.get(), TYPE);
		});
		if (as_at_fork) {
			continue;
		}
		for (auto &entry : columns) {
			auto &column = parts[entry.second];
			if (column.parent.IsValid() || !ShownAt(entry.second, NAME, snapshot_id, settlement)) {
				continue;
			}
			changed.columns.push_back(ColumnAt(entry.second, snapshot_id, settlement));
			auto &landed = changed.columns.back();
			auto type = DuckLakeTypes::FromColumnInfo(landed);
			auto own = column.OwnAt(snapshot_id);
			if (!own) {
				// not every metadata database can write the value of a variant
				if (!landed.initial_default.IsNull() && type.id() == LogicalTypeId::VARIANT) {
					changed.obstacle = Describe(entry.second) + " has a default of the type VARIANT";
				}
				continue;
			}
			changed.own_names.emplace(landed.id, NameOf(own));
			if (KeepsType(entry.second, snapshot_id, settlement)) {
				continue;
			}
			if (DuckLakeTypes::IsNested(type)) {
				changed.obstacle = Describe(entry.second) + " has other fields";
			} else if (!type.IsIntegral() || !DuckLakeTypes::FromString(TypeOf(own).ToString()).IsIntegral()) {
				// every metadata database widens a whole number as DuckDB does
				changed.obstacle = StringUtil::Format("%s has the type %s and not %s", Describe(entry.second),
				                                      type.ToString(), TypeName(TypeOf(own)));
			}
		}
	}
	return result;
}

set<idx_t> DuckLakeAlteredTable::Write(TableIndex table_id, const DuckLakeTableSettlement &settlement,
                                       DuckLakeBranchMerge &merge) const {
	merge.not_null_until[table_id] = settlement.not_null_until;
	merge.lost_target_bounds[table_id] = settlement.lost_bounds;
	auto left_snapshots = own_snapshots;
	for (idx_t index = 0; index < parts.size(); index++) {
		auto &part = parts[index];
		auto &settled = settlement.parts[index];
		if (!settled.left_out && settled.main_attributes.empty() && !part.WrittenByMain()) {
			// the rows of the branch land as they are
			for (auto &event : part.own_events) {
				left_snapshots.erase(event.first);
			}
			continue;
		}
		auto row_of = [&](idx_t key_id, idx_t branch_id, idx_t begin_snapshot) {
			DuckLakeDefinitionRow row;
			row.part.entry_id = table_id;
			row.part.kind = part.kind;
			row.part.key = part.key;
			row.part.id = part.column_id.IsValid() ? part.column_id.GetIndex() : key_id;
			row.branch_id = branch_id;
			row.begin_snapshot = begin_snapshot;
			return row;
		};
		set<idx_t> snapshots;
		for (auto &event : part.own_events) {
			snapshots.insert(event.first);
		}
		if (settled.gone_at.IsValid()) {
			snapshots.insert(settled.gone_at.GetIndex());
		}
		// what the snapshots show of it one after the other, first of all the row that main shows
		vector<Version> shown(part.AttributeCount(), part.on_main.get());
		Version row = part.on_main.get();
		map<idx_t, vector<Version>> versions;
		map<DuckLakeDefinitionRow, idx_t> ends;
		for (auto &snapshot_id : snapshots) {
			vector<Version> next;
			// a comment without a text goes with its column as well
			bool same = !row || settled.gone_at != optional_idx(snapshot_id);
			for (idx_t attribute = 0; attribute < part.AttributeCount(); attribute++) {
				next.push_back(ShownAt(index, attribute, snapshot_id, settlement));
				// a key is written again with the new name of a column it takes
				same = same && (part.IsKey() ? shown[attribute] == next.back()
				                             : SameAttribute(shown[attribute], next.back(), attribute));
			}
			if (same) {
				continue;
			}
			if (row) {
				ends[row_of(row->key_id, row->branch_id, row->begin_snapshot)] = snapshot_id;
			}
			row = next[0] ? &part.own_versions.at(snapshot_id) : nullptr;
			if (row) {
				versions[snapshot_id] = next;
			}
			left_snapshots.erase(snapshot_id);
			shown = std::move(next);
		}
		for (auto &own : part.own_versions) {
			auto own_row = row_of(own.second.key_id, own.second.branch_id, own.first);
			auto version = versions.find(own.first);
			if (version == versions.end()) {
				merge.left_out_rows.insert(own_row);
				continue;
			}
			if (!part.IsColumn()) {
				continue;
			}
			vector<Value> values;
			for (idx_t attribute = 0; attribute < COLUMN_ATTRIBUTE_COUNT; attribute++) {
				auto &held = COLUMN_ATTRIBUTES[attribute];
				for (idx_t i = held.first_value; i < held.first_value + held.value_count; i++) {
					values.push_back(version->second[attribute]->values[i]);
				}
			}
			bool same =
			    std::equal(values.begin(), values.end(), own.second.values.begin(),
			               [](const Value &left, const Value &right) { return Value::NotDistinctFrom(left, right); });
			if (!same) {
				values.push_back(part.parent.IsValid() ? Value::UBIGINT(part.parent.GetIndex()) : Value());
				merge.merged_columns.emplace(own_row, std::move(values));
			}
		}
		for (auto &own_end : part.own_ends) {
			auto ended = row_of(own_end.first[0], own_end.first[1], own_end.first[2]);
			auto end = ends.find(ended);
			if (end != ends.end() && end->second == own_end.second) {
				ends.erase(end);
			} else {
				merge.left_out_row_ends.insert(ended);
			}
		}
		merge.ended_definitions.insert(ends.begin(), ends.end());
	}
	return left_snapshots;
}

} // namespace duckdb
