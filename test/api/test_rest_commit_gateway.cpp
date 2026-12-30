#include "catch.hpp"
#include "httplib.hpp"
#include "test_helpers.hpp"

#include <thread>

using namespace duckdb;

// Named like an SQL test, so a pattern such as test/* selects it too
TEST_CASE("test/api/test_rest_commit_gateway.cpp", "[ducklake]") {
	DuckDB db(nullptr);
	Connection con(db);
	for (string extension : {"ducklake", "parquet"}) {
		if (con.Query("LOAD " + extension)->HasError()) {
			SKIP_TEST("requires the " + extension + " extension");
			return;
		}
	}
	// The gateway answers the first commits itself after the server carried them out
	struct GatewayAnswer {
		int32_t status;
		string body;
		string error;
	};
	const vector<GatewayAnswer> answers {
	    {500, R"({"error": {"type": "Timeout", "code": 500, "message": "type"}})", "status 500: type"},
	    {500, R"({"error": {"type": "Connection", "message": "code"}})", "status 500: code"},
	    {504, R"({"error": {"type": "Connection", "code": 504, "message": "status"}})", "status 504: status"},
	    {200, R"({"message": "timed out"})", "could not read the response"}};
	atomic<idx_t> commits {0};
	atomic<bool> answers_reads {false};
	string server_url;
	duckdb_httplib::Server gateway;
	auto relay = [&](const duckdb_httplib::Request &request, duckdb_httplib::Response &response) {
		if (answers_reads && !StringUtil::Contains(request.path, "/snapshots/")) {
			response.set_content("{}", "application/json");
			return;
		}
		duckdb_httplib::Client server(server_url);
		auto result = request.method == "GET"
		                  ? server.Get(request.target)
		                  : server.Post(request.target, request.body, request.get_header_value("Content-Type"));
		if (!result) {
			response.status = 502;
			return;
		}
		const idx_t commit = StringUtil::EndsWith(request.path, "/commit") ? commits++ : answers.size();
		const bool foreign = commit < answers.size();
		response.status = foreign ? answers[commit].status : result->status;
		response.set_content(foreign ? answers[commit].body : result->body, result->get_header_value("Content-Type"));
	};
	gateway.Get("/.*", relay);
	gateway.Post("/.*", relay);
	auto port = gateway.bind_to_any_port("127.0.0.1");
	if (port < 0) {
		SKIP_TEST("requires a port on 127.0.0.1");
		return;
	}

	auto path = TestCreatePath("rest_commit_gateway");
	REQUIRE_NO_FAIL(con.Query("ATTACH 'ducklake:" + path + ".db' AS lake (DATA_PATH '" + path + "')"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake.t (i INTEGER)"));
	auto served = con.Query("SELECT replace(listen_uri, '/lake', '') "
	                        "FROM ducklake_rest_serve('lake', host := '127.0.0.1')");
	REQUIRE_NO_FAIL(*served);
	server_url = served->Collection().GetValue(0, 0).ToString();
	std::thread listener([&]() { gateway.listen_after_bind(); });
	duckdb_httplib::detail::scope_exit cleanup([&]() {
		gateway.stop();
		listener.join();
		con.Query("CALL ducklake_rest_stop('" + server_url + "')");
	});
	gateway.wait_until_ready();
	REQUIRE_NO_FAIL(con.Query("ATTACH 'ducklake:rest:http://127.0.0.1:" + to_string(port) +
	                          "/lake' AS dl (DATA_INLINING_ROW_LIMIT 0)"));

	for (auto &answer : answers) {
		auto insert = con.Query("INSERT INTO dl.t VALUES (1)");
		REQUIRE(insert->HasError());
		REQUIRE_THAT(insert->GetError(), Catch::Matchers::Contains(answer.error));
	}
	auto result = con.Query("SELECT sum(i) FROM lake.t");
	REQUIRE(CHECK_COLUMN(result, 0, {4}));

	// The server rejects this commit, so its file is removed
	REQUIRE_NO_FAIL(con.Query("CALL lake.set_option('require_commit_message', true)"));
	auto rejected = con.Query("INSERT INTO dl.t VALUES (1)");
	REQUIRE(rejected->HasError());
	REQUIRE_THAT(rejected->GetError(), Catch::Matchers::Contains("Commit Information for the snapshot is required"));
	result = con.Query("SELECT count(*) FROM glob('" + path + "/**/*.parquet')");
	REQUIRE(CHECK_COLUMN(result, 0, {4}));

	// An answer of the gateway to a read is no empty result
	answers_reads = true;
	for (string query :
	     {"FROM dl.t", "FROM dl.snapshots()", "FROM ducklake_branches('dl')",
	      "FROM ducklake_table_insertions('dl', 'main', 't', 0, 1)", "CALL ducklake_merge_adjacent_files('dl')"}) {
		result = con.Query(query);
		REQUIRE(result->HasError());
		REQUIRE_THAT(result->GetError(), Catch::Matchers::Contains("missing required field"));
	}
}
