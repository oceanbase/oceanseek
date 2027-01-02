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

Id fork_workspace(Database &db, std::string_view from, std::string_view name)
{
  validate_name(from);
  validate_name(name);
  // One autocommitted statement locks the same source row as a write.
  // Pin its head in the child. Only the first subsequent write needs to
  // advance the parent, even if many siblings share this cutoff.
  const Id child = random_id();
  db.query("INSERT INTO ofs_workspace(workspace,name,source_id,cutoff,head,next_inode) SELECT " +
           to_string(child) + "," + hex(name) + ",workspace,head,head+1,next_inode FROM ofs_workspace "
           "WHERE name=" + hex(from) + " FOR UPDATE");
  if (db.affected_rows() != 1) {
    throw std::runtime_error("source workspace not found");
  }
  return child;
}

void purge_rows(Database &db, Id workspace)
{
  // A large tree can exceed the per-statement timeout even on local storage.
  // Keep the caller's transaction and workspace lock across all batches so
  // a failed drop can never leave a visible, partially reclaimed workspace.
  constexpr uint64_t batch = 2048;
  for (auto table : {"ofs_block", "ofs_edge", "ofs_inode", "ofs_workspace"}) {
    const auto sql = "DELETE FROM " + std::string(table) + " WHERE workspace=" +
                     to_string(workspace) + " LIMIT " + to_string(batch);
    do {
      db.query(sql);
    } while (db.affected_rows() == batch);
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
    // The locked parent excludes new forks. Never lock downwards here:
    // another drop can hold a sibling while waiting for this same parent.
    // Its uncommitted deletion remains visible as a live reference until
    // it gets the parent lock and repeats this check under READ COMMITTED.
    if (parent.empty() ||
        !db.query("SELECT workspace FROM ofs_workspace WHERE source_id=" + to_string(workspace) +
                  " LIMIT 1").empty()) {
      break;
    }
    purge_rows(db, workspace);
    workspace = number(parent.front()[0]);
  }
  tx.commit();
}

} // namespace oceanfs
