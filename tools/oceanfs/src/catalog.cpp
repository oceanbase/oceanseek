// SPDX-License-Identifier: Apache-2.0
#include "store.h"

#include <cerrno>
#include <sys/random.h>
#include <system_error>

namespace oceanfs {

using std::to_string;

[[noreturn]] void fail(int error)
{
  throw std::system_error(error, std::generic_category());
}

Id random_id()
{
  Id id = 0;
  do {
    if (getrandom(&id, sizeof(id), 0) != sizeof(id)) {
      fail(EIO);
    }
    id &= INT64_MAX;
  } while (id == 0);
  return id;
}

void validate_name(std::string_view name)
{
  constexpr auto allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-";
  if (name.empty() || name.size() > 128 || name == "." || name == ".." ||
      name.find_first_not_of(allowed) != std::string_view::npos) {
    throw std::runtime_error("workspace names must be 1-128 ASCII letters, digits, dots, '_' or '-'");
  }
}

Id find_workspace(Database &db, std::string_view name)
{
  validate_name(name);
  auto rows = db.query("SELECT workspace FROM ofs_workspace WHERE name=" + hex(name));
  if (rows.empty()) {
    throw std::runtime_error("workspace not found");
  }
  return number(rows.front()[0]);
}

void fork_workspace(Database &db, std::string_view from, std::string_view name)
{
  validate_name(from);
  validate_name(name);
  Transaction tx(db);
  auto rows = db.query("SELECT workspace,head,next_inode FROM ofs_workspace WHERE name=" + hex(from) +
                       " FOR UPDATE");
  if (rows.empty()) {
    throw std::runtime_error("source workspace not found");
  }
  const Row &r = rows.front();
  // All mutations lock this row. Both branches start above the frozen head,
  // making epochs strictly increasing along each visible ancestry chain.
  // Siblings can use the same epoch because neither sees the other's rows.
  db.query("INSERT INTO ofs_workspace(workspace,name,source_id,cutoff,head,next_inode) VALUES (" +
           to_string(random_id()) + "," + hex(name) + "," + r[0] + "," + r[1] + "," + r[1] + "+1," + r[2] + ")");
  db.query("UPDATE ofs_workspace SET head=head+1 WHERE workspace=" + r[0]);
  tx.commit();
}

void purge_rows(Database &db, Id workspace)
{
  for (auto table : {"ofs_block", "ofs_edge", "ofs_inode", "ofs_workspace"}) {
    db.query("DELETE FROM " + std::string(table) + " WHERE workspace=" + to_string(workspace));
  }
}

void drop_workspace(Database &db, Id workspace, std::string_view name)
{
  Transaction tx(db);
  // Check the name again after acquiring the local mount lock. A competing
  // drop and re-import may already have reused the human-readable name.
  auto current = db.query("SELECT workspace FROM ofs_workspace WHERE workspace=" + to_string(workspace) +
                          " AND name=" + hex(name) + " FOR UPDATE");
  if (current.empty()) {
    fail(ENOENT);
  }
  db.query("UPDATE ofs_workspace SET name=NULL WHERE workspace=" + to_string(workspace));
  // An unnamed ancestor is still part of every descendant's snapshot.
  while (workspace != 0) {
    auto parent = db.query("SELECT source_id FROM ofs_workspace WHERE workspace=" + to_string(workspace) +
                           " AND name IS NULL FOR UPDATE");
    if (parent.empty() ||
        !db.query("SELECT workspace FROM ofs_workspace WHERE source_id=" + to_string(workspace) +
                  " LIMIT 1 FOR UPDATE").empty()) {
      break;
    }
    purge_rows(db, workspace);
    workspace = number(parent.front()[0]);
  }
  tx.commit();
}

} // namespace oceanfs
