// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "sql.h"

#include <filesystem>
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
void fork_workspace(Database &db, std::string_view from, std::string_view name);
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

// A view has one writer (one local mount). Other workspaces can only
// advance our head. The lineage and all ancestor cutoffs are immutable.
class View {
public:
  View(Database &db, Id workspace, std::string_view name);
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
  void resize(Node &node, Id length, Id epoch);
  void save(Id epoch, const Node &node);
  void link(Id epoch, Id parent, std::string_view name, Id inode);
  std::string read_range(Id inode, Id offset, size_t length);

  Database &db_;
  Id workspace_;
  std::string scope_;
  std::unordered_map<Id, Node> nodes_;
};

void mount_workspace(std::string_view name, const std::filesystem::path &path);
void unmount_workspace(const std::filesystem::path &path);
void list_workspaces(Database &db);
void drop(Database &db, std::string_view name);

} // namespace oceanfs
