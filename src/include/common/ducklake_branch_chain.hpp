//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_branch_chain.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct DuckLakeBranchInfo;

//! A branch of the chain with the last snapshot of it the chain reads, unset for the attached branch
struct DuckLakeBranchSegment {
	idx_t branch_id;
	optional_idx last_snapshot;
	//! The snapshot the segment begins behind, unset for one that begins with the branch
	optional_idx after_snapshot;

	bool operator==(const DuckLakeBranchSegment &other) const {
		return branch_id == other.branch_id && last_snapshot == other.last_snapshot &&
		       after_snapshot == other.after_snapshot;
	}
	//! Whether the segment holds the snapshot of its branch
	bool Contains(idx_t snapshot_id) const;
};

//! The branches a branch reads through, from the root to the branch itself
class DuckLakeBranchChain {
public:
	explicit DuckLakeBranchChain(vector<DuckLakeBranchSegment> segments);

	//! The chain of main alone, one segment without a cap
	static DuckLakeBranchChain Main();
	//! The chain of one branch alone, one segment without a cap
	static DuckLakeBranchChain OfBranch(idx_t branch_id);
	//! Walks the parents of the branch to the root, fails on a cycle or a missing parent
	static DuckLakeBranchChain Resolve(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id);
	//! The newest snapshot both chains read, unset for one branch, false when they share no root
	static bool SharedSnapshot(const DuckLakeBranchChain &left, const DuckLakeBranchChain &right,
	                           optional_idx &snapshot_id);
	//! The nearest named ancestor or main, if its parents reach one
	static optional_ptr<const DuckLakeBranchInfo> FindNamedParent(const vector<DuckLakeBranchInfo> &branches,
	                                                              const DuckLakeBranchInfo &branch);
	//! Whether the branch continues from the row with the id, directly or through other rows
	static bool ContinuesFrom(const vector<DuckLakeBranchInfo> &branches, const DuckLakeBranchInfo &branch,
	                          idx_t branch_id);
	//! The branch with the name that takes the commits of a merge or a rebase, the nearest one above when none does
	static optional_ptr<const DuckLakeBranchInfo> FindTarget(const vector<DuckLakeBranchInfo> &branches,
	                                                         const DuckLakeBranchInfo &branch, const string &name,
	                                                         bool rebase);
	//! The same for the id of the target
	static optional_ptr<const DuckLakeBranchInfo> FindTarget(const vector<DuckLakeBranchInfo> &branches,
	                                                         const DuckLakeBranchInfo &branch, idx_t target_id,
	                                                         bool rebase);
	//! The branch with the id, if any
	static optional_ptr<const DuckLakeBranchInfo> FindBranch(const vector<DuckLakeBranchInfo> &branches,
	                                                         idx_t branch_id);
	//! The last branch of that name, case ignored
	static optional_ptr<const DuckLakeBranchInfo> FindBranch(const vector<DuckLakeBranchInfo> &branches,
	                                                         const string &name);
	//! The last branch of that name outside the ignored ones
	static optional_ptr<const DuckLakeBranchInfo> FindBranch(const vector<DuckLakeBranchInfo> &branches,
	                                                         const string &name,
	                                                         const vector<DuckLakeBranchInfo> &ignored);
	//! The highest snapshot a child forks the branch at, unset when no branch forks from it
	static optional_idx YoungestFork(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id = 0);

	//! The attached branch
	idx_t BranchId() const;
	bool OnBranch() const;
	//! The chain of the last branch alone, as far as this chain reads it
	DuckLakeBranchChain OwnSegment() const;
	//! The number of leading rows that both chains share
	idx_t SharedRows(const DuckLakeBranchChain &other) const;
	//! The rows behind the shared ones, those a merge into the branch of the other chain replays
	DuckLakeBranchChain Beyond(const DuckLakeBranchChain &other) const;
	//! The rows from the one that holds the snapshot on
	DuckLakeBranchChain From(idx_t snapshot_id) const;
	//! What the chain reads behind a snapshot, which is not the last one of its row
	DuckLakeBranchChain Behind(idx_t snapshot_id) const;
	//! The snapshot of its parent the attached branch forks at, unset for a chain of one segment
	optional_idx ForkSnapshot() const;
	//! The segments from the root to the attached branch
	const vector<DuckLakeBranchSegment> &Segments() const;
	//! The cap of the segment at the position, unset for the attached branch
	optional_idx SegmentCap(idx_t position) const;
	//! The read snapshot clamped to the cap of the segment at the position, unclamped without a position or a cap
	idx_t SnapshotBound(optional_idx position, idx_t read_snapshot) const;
	//! The predicate selecting the rows of the chain view, each segment capped by its cap
	//! Prefix "" gives bare column names, "v" gives v.branch_id and v.snapshot_id, both columns can be renamed
	string Predicate(const string &prefix, const string &snapshot_column = "snapshot_id",
	                 const string &branch_column = "branch_id") const;
	//! The CASE mapping the branch column of a row to the position of its segment, root first
	string SegmentPosition(const string &prefix, const string &branch_column = "branch_id") const;
	//! Whether the view of the chain holds the snapshot of the branch
	bool Contains(idx_t branch_id, idx_t snapshot_id) const;
	//! Whether the chain reads through the branch
	bool HoldsBranch(idx_t branch_id) const;
	//! The branch whose segment holds the snapshot id
	idx_t OwnerOf(idx_t snapshot_id) const;

private:
	const DuckLakeBranchSegment &SegmentOf(idx_t snapshot_id) const;

	vector<DuckLakeBranchSegment> segments;
};

//! The snapshots a chain reads above one snapshot up to another
struct DuckLakeBranchSide {
	DuckLakeBranchSide(DuckLakeBranchChain chain_p, idx_t base_id_p, idx_t after_snapshot_p, idx_t last_snapshot_p);

	DuckLakeBranchChain chain;
	//! The branch the chain is held against
	idx_t base_id;
	idx_t after_snapshot;
	idx_t last_snapshot;

	//! Selects the rows of the side by branch_id and snapshot_id
	string Predicate() const;
};

} // namespace duckdb
