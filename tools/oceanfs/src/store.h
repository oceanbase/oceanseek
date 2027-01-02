// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "sql.h"

#include <filesystem>
#include <map>
#include <sys/stat.h>
#include <unordered_map>

namespace oceanfs {

constexpr size_t block_size = 64 * 1024;
constexpr Id root_inode = 1;
constexpr size_t max_name = 255;

[[noreturn]] void fail(int error);
Id random_id();
void validate_name(std::string_view name);
Id find_workspace(Database &db, std::string_view name);
void import_tree(Database &db, const std::filesystem::path &source, std::string_view name);
Id fork_workspace(Database &db, std::string_view from, std::string_view name);
void drop_workspace(Database &db, Id workspace, std::string_view name);
void purge_rows(Database &db, Id workspace);

struct Node {
  Id id;
  Id parent;
  mode_t mode;
  Id size;
  int64_t mtime;
  int64_t ctime;
  std::string target;
};

struct Entry {
  std::string name;
  Id inode;
};

struct Attributes {
  const mode_t *mode;
  const off_t *size;
  const timespec *mtime;
  bool touch;
};

int64_t nanos(timespec ts);
std::string inode_values(Id workspace, Id epoch, const Node &node);
std::string edge_values(Id workspace, Id epoch, Id parent, std::string_view name, Id inode);

// Entries are populated by ordinary reads. The SQL tables remain authoritative.
struct ReadCache {
  std::unordered_map<Id, Node> nodes;
  std::map<std::pair<Id, std::string>, Id> names;
  std::map<std::pair<Id, Id>, std::string> chunks;
  size_t bytes = 0;
};

struct Snapshot {
  Id child, parent, cutoff;
  std::string scope;
  std::shared_ptr<ReadCache> cache;
};

// A view has one writer (one local mount). Other workspaces can pin
// its head. The lineage and all ancestor cutoffs are immutable.
class View {
public:
  View(Database &db, Id workspace, std::string_view name);
  View(Database &db, const Snapshot &snapshot);
  Snapshot snapshot(Id child);
  Node stat(Id inode);
  Node lookup(Id parent, std::string_view name);
  std::vector<Entry> entries(Id parent);
  Node create(Id parent, std::string_view name, mode_t mode, std::string target = {});
  void remove(Id parent, std::string_view name, bool directory);
  void rename(Id parent, std::string_view name, Id dest, std::string_view new_name, bool exclusive);
  std::string read(Id inode, off_t offset, size_t length);
  void write(Id inode, off_t offset, std::string_view bytes);
  Node setattr(Id inode, const Attributes &attributes);

private:
  Id lookup_id(Id parent, std::string_view name);
  void patch(Block &block, size_t offset);
  void resize(Node &node, Id length, Id epoch);
  void save(Id epoch, const Node &node);
  void link(Id epoch, Id parent, std::string_view name, Id inode);
  std::string read_range(Id inode, Id offset, size_t length);

  Database &db_;
  Id workspace_;
  std::string scope_;
  std::shared_ptr<ReadCache> cache_ = std::make_shared<ReadCache>();
};

void mount_workspace(std::string_view name, const std::filesystem::path &path);
void unmount_workspace(const std::filesystem::path &path);
void list_workspaces(Database &db);
void drop(Database &db, std::string_view name);

} // namespace oceanfs
