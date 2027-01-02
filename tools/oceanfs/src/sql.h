// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <mysql.h>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace oceanfs {

using Id = uint64_t;
using Row = std::vector<std::string>;
using Rows = std::vector<Row>;

// Decimal integers and hex literals keep arbitrary filenames independent of
// connection collation and NO_BACKSLASH_ESCAPES. Blocks use the binary protocol.
std::string hex(std::string_view bytes);
uint64_t number(std::string_view value);

struct SqlError : std::runtime_error {
  explicit SqlError(unsigned code);
  unsigned code;
};

struct Block {
  Id workspace;
  Id inode;
  Id part;
  Id epoch;
  std::string bytes;
  // -1 replaces the entire block (including a zero tail). Otherwise apply
  // these bytes over the earlier epochs at the indicated offset.
  int patch_offset = -1;
};

class Database {
public:
  Database() : db_(nullptr, mysql_close), statement_(nullptr, mysql_stmt_close) {}
  void begin();
  Rows query(const std::string &sql);
  uint64_t affected_rows() const { return mysql_affected_rows(db_.get()); }
  void put_blocks(std::vector<Block> &blocks);

private:
  void connect();
  std::unique_ptr<MYSQL, decltype(&mysql_close)> db_;
  std::unique_ptr<MYSQL_STMT, decltype(&mysql_stmt_close)> statement_;
  size_t prepared_count_ = 0;
  bool isolation_set_ = false;
};

// Never reconnect mid-transaction, or retry a commit with uncertain outcome.
class Transaction {
public:
  explicit Transaction(Database &db);
  ~Transaction();
  Transaction(const Transaction &) = delete;
  Transaction &operator=(const Transaction &) = delete;
  void commit();

private:
  Database &db_;
  bool active_ = true;
};

} // namespace oceanfs
