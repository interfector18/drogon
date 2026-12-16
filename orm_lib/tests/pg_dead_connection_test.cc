#define DROGON_TEST_MAIN
#include <drogon/drogon_test.h>
#include <drogon/HttpAppFramework.h>
#include <drogon/config.h>
#include <drogon/orm/DbClient.h>

#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using drogon::orm::DbClient;
using drogon::orm::DbClientPtr;
using drogon::orm::DrogonDbException;
using drogon::orm::Result;

#if USE_POSTGRESQL

// The server closes a connection while a query is running on it. The pool must
// fail that query, drop the connection and open a new one, instead of keeping
// the dead connection and failing every later query with it.

static std::string connInfo()
{
    const char *info = std::getenv("DROGON_TEST_PG_CONNINFO");
    return info ? info
                : "host=127.0.0.1 port=5432 dbname=postgres user=postgres "
                  "password=12345 client_encoding=utf8";
}

// "ok" when the query succeeds, "error" when it fails, "hang" when neither
// callback runs in time.
static std::string run(const DbClientPtr &client, const std::string &sql)
{
    auto done = std::make_shared<std::promise<std::string>>();
    auto outcome = done->get_future();
    client->execSqlAsync(
        sql,
        [done](const Result &) { done->set_value("ok"); },
        [done](const DrogonDbException &) { done->set_value("error"); });
    if (outcome.wait_for(10s) != std::future_status::ready)
        return "hang";
    return outcome.get();
}

static bool recovers(const DbClientPtr &client, const std::string &sql)
{
    for (int i = 0; i < 50; ++i)
    {
        if (run(client, sql) == "ok")
            return true;
        std::this_thread::sleep_for(100ms);
    }
    return false;
}

static void terminateWhileRunning(
    const std::shared_ptr<drogon::test::Case> &TEST_CTX,
    const DbClientPtr &admin,
    const DbClientPtr &client,
    const std::string &appName,
    const std::string &sql)
{
    auto done = std::make_shared<std::promise<std::string>>();
    auto outcome = done->get_future();
    client->execSqlAsync(
        sql,
        [done](const Result &) { done->set_value("ok"); },
        [done](const DrogonDbException &) { done->set_value("error"); });
    std::this_thread::sleep_for(300ms);
    auto killed = admin->execSqlSync(
        "select pg_terminate_backend(pid) from pg_stat_activity where "
        "application_name = '" +
        appName + "' and state = 'active'");
    CHECK(killed.size() == 1);
    REQUIRE(outcome.wait_for(10s) == std::future_status::ready);
    CHECK(outcome.get() == "error");
}

DROGON_TEST(PgTerminatedDuringPlainQuery)
{
    auto admin = DbClient::newPgClient(connInfo(), 1);
    auto client =
        DbClient::newPgClient(connInfo() + " application_name=dead_plain", 1);
    REQUIRE(recovers(client, "select 1"));
    terminateWhileRunning(
        TEST_CTX, admin, client, "dead_plain", "select pg_sleep(5)");
    CHECK(recovers(client, "select 1"));
    // The pool must be stable, not just lucky once.
    for (int i = 0; i < 20; ++i)
        CHECK(run(client, "select 1") == "ok");
}

DROGON_TEST(PgTerminatedDuringTransaction)
{
    auto admin = DbClient::newPgClient(connInfo(), 1);
    auto client =
        DbClient::newPgClient(connInfo() + " application_name=dead_trans", 1);
    REQUIRE(recovers(client, "select 1"));
    {
        auto trans = client->newTransaction();
        terminateWhileRunning(
            TEST_CTX, admin, trans, "dead_trans", "select pg_sleep(5)");
    }
    CHECK(recovers(client, "select 1"));
    bool committed = false;
    try
    {
        auto trans = client->newTransaction();
        trans->execSqlSync("select 1");
        trans->commitSync();
        committed = true;
    }
    catch (const DrogonDbException &)
    {
    }
    CHECK(committed);
}

// Queries already queued behind the killed one must get an answer.
DROGON_TEST(PgTerminatedWithQueuedQueries)
{
    auto admin = DbClient::newPgClient(connInfo(), 1);
    auto client =
        DbClient::newPgClient(connInfo() + " application_name=dead_queue", 1);
    REQUIRE(recovers(client, "select 1"));
    client->execSqlAsync(
        "select pg_sleep(5)",
        [](const Result &) {},
        [](const DrogonDbException &) {});
    std::vector<std::future<std::string>> queued;
    for (int i = 0; i < 20; ++i)
    {
        auto done = std::make_shared<std::promise<std::string>>();
        queued.push_back(done->get_future());
        client->execSqlAsync(
            "select " + std::to_string(i),
            [done](const Result &) { done->set_value("ok"); },
            [done](const DrogonDbException &) { done->set_value("error"); });
    }
    std::this_thread::sleep_for(300ms);
    admin->execSqlSync(
        "select pg_terminate_backend(pid) from pg_stat_activity where "
        "application_name = 'dead_queue' and state = 'active'");
    int ok = 0;
    for (auto &outcome : queued)
    {
        REQUIRE(outcome.wait_for(10s) == std::future_status::ready);
        ok += outcome.get() == "ok";
    }
    // They were never sent, so the new connection can run all of them.
    CHECK(ok == 20);
}

// Commands queued inside the transaction, including its commit, must fail: they
// can't continue on another connection.
DROGON_TEST(PgTerminatedWithQueuedTransactionCommands)
{
    auto admin = DbClient::newPgClient(connInfo(), 1);
    auto client =
        DbClient::newPgClient(connInfo() + " application_name=dead_tqueue", 1);
    REQUIRE(recovers(client, "select 1"));
    std::vector<std::future<std::string>> queued;
    {
        auto trans = client->newTransaction();
        for (const char *sql : {"select pg_sleep(5)", "select 1", "select 2"})
        {
            auto done = std::make_shared<std::promise<std::string>>();
            queued.push_back(done->get_future());
            trans->execSqlAsync(
                sql,
                [done](const Result &) { done->set_value("ok"); },
                [done](const DrogonDbException &) {
                    done->set_value("error");
                });
        }
        auto done = std::make_shared<std::promise<std::string>>();
        queued.push_back(done->get_future());
        trans->commitAsync([done]() { done->set_value("ok"); },
                           [done](const DrogonDbException &) {
                               done->set_value("error");
                           });
    }
    std::this_thread::sleep_for(300ms);
    admin->execSqlSync(
        "select pg_terminate_backend(pid) from pg_stat_activity where "
        "application_name = 'dead_tqueue' and state = 'active'");
    for (auto &outcome : queued)
    {
        REQUIRE(outcome.wait_for(10s) == std::future_status::ready);
        CHECK(outcome.get() == "error");
    }
    CHECK(recovers(client, "select 1"));
}

#endif

int main(int argc, char **argv)
{
    trantor::Logger::setLogLevel(trantor::Logger::kError);
    return drogon::test::run(argc, argv);
}
