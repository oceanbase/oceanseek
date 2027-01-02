// SPDX-License-Identifier: Apache-2.0
#include "sql.h"

#include <charconv>
#include <cstdlib>
#include <limits>

namespace oceanfs {

static const char *setting(const char *key, const char *fallback)
{
  const char *value = std::getenv(key);
  return value && *value ? value : fallback;
}

std::string hex(std::string_view bytes)
{
  constexpr char digits[] = "0123456789abcdef";
  std::string sql;
  sql.reserve(3 + 2 * bytes.size());
  sql += "X'";
  for (unsigned char c : bytes) {
    sql += digits[c >> 4];
    sql += digits[c & 15];
  }
  sql += "'";
  return sql;
}

uint64_t number(std::string_view value)
{
  uint64_t n = 0;
  auto result = std::from_chars(value.data(), value.data() + value.size(), n);
  if (result.ec != std::errc() || result.ptr != value.data() + value.size()) {
    throw std::runtime_error("expected an unsigned decimal integer");
  }
  return n;
}

SqlError::SqlError(unsigned error)
    : std::runtime_error("OceanSeek error " + std::to_string(error)), code(error)
{}

void Database::connect()
{
  if (db_) return;
  std::unique_ptr<MYSQL, decltype(&mysql_close)> pending(mysql_init(nullptr), mysql_close);
  const auto port = number(setting("OCEANFS_PORT", "2881"));
  const auto *database = setting("OCEANFS_DATABASE", nullptr);
  if (!database || port == 0 || port > 65535) {
    throw std::runtime_error("select a dedicated database with OCEANFS_DATABASE and check OCEANFS_PORT");
  }
  if (!pending) {
    throw std::bad_alloc();
  }
  unsigned int connect_timeout = 5, io_timeout = 60, local_files = 0;
  my_bool reconnect = 0;
  mysql_options(pending.get(), MYSQL_OPT_CONNECT_TIMEOUT, &connect_timeout);
  mysql_options(pending.get(), MYSQL_OPT_READ_TIMEOUT, &io_timeout);
  mysql_options(pending.get(), MYSQL_OPT_WRITE_TIMEOUT, &io_timeout);
  mysql_options(pending.get(), MYSQL_OPT_LOCAL_INFILE, &local_files);
  mysql_options(pending.get(), MYSQL_OPT_RECONNECT, &reconnect);
  if (!mysql_real_connect(pending.get(), setting("OCEANFS_HOST", "127.0.0.1"),
                          setting("OCEANFS_USER", "root"), setting("OCEANFS_PASSWORD", ""),
                          database, static_cast<unsigned>(port), nullptr, 0)) {
    throw SqlError(mysql_errno(pending.get()));
  }
  db_ = std::move(pending);
}

Rows Database::query(const std::string &sql)
{
  connect();
  MYSQL *mysql = db_.get();
  if (mysql_real_query(mysql, sql.data(), sql.size()) != 0) {
    throw SqlError(mysql_errno(mysql));
  }
  Rows rows;
  if (mysql_field_count(mysql) != 0) {
    std::unique_ptr<MYSQL_RES, decltype(&mysql_free_result)> result(mysql_store_result(mysql), mysql_free_result);
    if (!result) {
      throw SqlError(mysql_errno(mysql));
    }
    rows.reserve(mysql_num_rows(result.get()));
    const unsigned fields = mysql_num_fields(result.get());
    while (MYSQL_ROW values = mysql_fetch_row(result.get())) {
      auto lengths = mysql_fetch_lengths(result.get());
      Row row;
      row.reserve(fields);
      for (unsigned i = 0; i < fields; ++i) {
        row.emplace_back(values[i] ? values[i] : "", lengths[i]);
      }
      rows.push_back(std::move(row));
    }
  }
  return rows;
}

void Database::put_blocks(std::vector<Block> &blocks)
{
  if (blocks.empty()) {
    return;
  }
  connect();
  if (!statement_ || prepared_count_ != blocks.size()) {
    std::string sql = "INSERT INTO ofs_block(workspace,inode,part,epoch,payload,patch_offset) VALUES ";
    for (size_t i = 0; i < blocks.size(); ++i) {
      sql += i == 0 ? "(?,?,?,?,?,?)" : ",(?,?,?,?,?,?)";
    }
    sql += " ON DUPLICATE KEY UPDATE payload=VALUES(payload),patch_offset=VALUES(patch_offset)";
    statement_.reset(mysql_stmt_init(db_.get()));
    prepared_count_ = 0;
    if (!statement_) {
      throw SqlError(mysql_errno(db_.get()));
    }
    if (mysql_stmt_prepare(statement_.get(), sql.data(), sql.size()) != 0) {
      throw SqlError(mysql_stmt_errno(statement_.get()));
    }
    prepared_count_ = blocks.size();
  }
  std::vector<MYSQL_BIND> args(6 * blocks.size());
  size_t i = 0;
  for (auto &block : blocks) {
    for (Id *field : {&block.workspace, &block.inode, &block.part, &block.epoch}) {
      auto &arg = args[i++];
      arg.buffer_type = MYSQL_TYPE_LONGLONG;
      arg.buffer = field;
      arg.is_unsigned = true;
    }
    auto &arg = args[i++];
    arg.buffer_type = MYSQL_TYPE_BLOB;
    arg.buffer = block.bytes.data();
    arg.buffer_length = block.bytes.size();
    arg.length = &arg.buffer_length;
    auto &patch = args[i++];
    patch.buffer_type = MYSQL_TYPE_LONG;
    patch.buffer = &block.patch_offset;
  }
  if (mysql_stmt_bind_param(statement_.get(), args.data()) || mysql_stmt_execute(statement_.get())) {
    throw SqlError(mysql_stmt_errno(statement_.get()));
  }
  blocks.clear();
}

void Database::begin()
{
  // Child probes need a fresh committed view *after* locking their parent.
  // Configure this once, only on connections that start transactions.
  if (!isolation_set_) {
    query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED");
    isolation_set_ = true;
  }
  query("START TRANSACTION");
}

Transaction::Transaction(Database &db) : db_(db)
{
  db_.begin();
}

Transaction::~Transaction()
{
  if (active_) {
    try {
      db_.query("ROLLBACK");
    } catch (...) {
      // The original error must escape. Disconnecting also rolls back.
    }
  }
}

void Transaction::commit()
{
  db_.query("COMMIT");
  active_ = false;
}

} // namespace oceanfs
