#include "catch.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// Named like an SQL test, so a pattern such as test/* selects it too
TEST_CASE("test/api/test_prepared_set_default.cpp", "[ducklake]") {
	DuckDB db(nullptr);
	Connection con(db);
	for (string extension : {"ducklake", "parquet"}) {
		if (con.Query("LOAD " + extension)->HasError()) {
			SKIP_TEST("requires the " + extension + " extension");
			return;
		}
	}
	REQUIRE_NO_FAIL(con.Query("ATTACH 'ducklake:" + TestCreatePath("prepared_set_default.db") +
	                          "' AS lake (DATA_PATH '" + TestCreatePath("prepared_set_default") + "')"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake.t (i INTEGER, state VARCHAR)"));

	// PREPARE does not take this statement, a client can prepare it
	auto prepared = con.Prepare("ALTER TABLE lake.t ALTER state SET DEFAULT 'new'");
	REQUIRE(!prepared->HasError());
	// Behind a rollback and behind a run that changes nothing the next run takes the same plan
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(prepared->Execute());
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
	for (idx_t i = 0; i < 3; i++) {
		REQUIRE_NO_FAIL(prepared->Execute());
		REQUIRE_NO_FAIL(con.Query("INSERT INTO lake.t (i) VALUES (1)"));
	}
	auto result = con.Query("SELECT state FROM lake.t");
	REQUIRE(CHECK_COLUMN(result, 0, {"new", "new", "new"}));
}
