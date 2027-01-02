$version: "2"
$operationInputSuffix: "Request"
$operationOutputSuffix: "Response"

namespace ducklake.rest

/// Cherry picks a commit of a branch, or a range of commits, on the server.
///
/// The server runs `ducklake_cherry_pick` on the catalog that it serves, writes the rows itself and commits them in the
/// transaction of the request. A server whose catalog is on another server answers with a `501`.
///
/// A pick that fails although it is published, or can be, fails with an IO error as a commit does, see
/// [Commit scheduling](#commit-scheduling).
///
/// The server finishes a pick also when its client has gone or stopped waiting. The pick landed if a new snapshot has
/// the message of the commit or, for a commit without one, its rows. No such snapshot can mean that the server is still
/// at work, and a request that is sent again then can pick the commit twice. The client repeats it only when the server
/// has ended the first request, which a stop of the server (`ducklake_rest_stop`) waits for.
@http(method: "POST", uri: "/v1/cherry-picks")
operation CherryPick {
    input := {
        /// The branch that holds the commit, `main` included.
        @required
        branch_name: String

        /// The snapshot of the commit, the first one of a range.
        @required
        snapshot_id: UInt64

        /// The other options of `ducklake_cherry_pick` as text, e.g. `{"end_snapshot": "12"}`.
        /// The request fails if the server does not know an option.
        options: StringMap = {}

        /// The `catalog_token` that `config` returned, absent for `main`.
        /// The request fails with a `400` if another DuckLake or branch is served under the prefix by now.
        catalog_token: String
    }

    output := {
        /// The snapshot that holds the pick.
        @required
        snapshot_id: UInt64

        /// The tables that the pick changed.
        tables: CherryPickedTableList = []
    }
}

/// The rows that a cherry pick changed in a table.
structure CherryPickedTable {
    /// The schema of the table.
    @required
    schema_name: String

    /// The name of the table.
    @required
    table_name: String

    /// The number of rows that the pick inserted.
    @required
    rows_inserted: UInt64

    /// The number of rows that the pick updated.
    @required
    rows_updated: UInt64

    /// The number of rows that the pick deleted.
    @required
    rows_deleted: UInt64
}

list CherryPickedTableList {
    member: CherryPickedTable
}
