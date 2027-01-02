// SPDX-License-Identifier: Apache-2.0
#include "store.h"

#include <algorithm>
#include <limits>
#include <unordered_set>

namespace oceanfs {

using std::to_string;

int64_t nanos(timespec ts)
{
  int64_t seconds = 0;
  if (__builtin_mul_overflow(ts.tv_sec, 1000000000LL, &seconds) ||
      __builtin_add_overflow(seconds, ts.tv_nsec, &seconds)) {
    fail(EOVERFLOW);
  }
  return seconds;
}

static int64_t now()
{
  timespec ts{};
  if (clock_gettime(CLOCK_REALTIME, &ts) != 0) {
    fail(errno);
  }
  return nanos(ts);
}

std::string inode_values(Id workspace, Id epoch, const Node &node)
{
  return "(" + to_string(workspace) + "," + to_string(node.id) + "," + to_string(epoch) + "," +
         to_string(node.parent) + "," + to_string(node.mode) + "," + to_string(node.size) + "," +
         to_string(node.mtime) + "," + to_string(node.ctime) + "," + hex(node.target) + ")";
}

std::string edge_values(Id workspace, Id epoch, Id parent, std::string_view name, Id inode)
{
  return "(" + to_string(workspace) + "," + to_string(parent) + "," + hex(name) + "," +
         to_string(epoch) + "," + to_string(inode) + ")";
}

// Reads in the mounted view need no locks. Every write, including updates
// through open file descriptors, must acquire the current head in its own
// transaction. Never cache it across the commit boundary.
class Mutation {
public:
  Mutation(Database &db, Id workspace) : tx_(db)
  {
    auto rows = db.query("SELECT head,next_inode FROM ofs_workspace WHERE workspace=" +
                         to_string(workspace) + " AND name IS NOT NULL FOR UPDATE");
    if (rows.empty()) {
      fail(ESTALE);
    }
    epoch = number(rows.front()[0]);
    next = number(rows.front()[1]);
  }

  void commit() { tx_.commit(); }

  Id epoch;
  Id next;

private:
  Transaction tx_;
};

View::View(Database &db, Id workspace, std::string_view name) : db_(db), workspace_(workspace)
{
  std::unordered_set<Id> seen;
  scope_ = "(";
  Id cutoff = 0;
  while (workspace != 0) {
    if (!seen.insert(workspace).second) {
      fail(ELOOP);
    }
    const auto id = to_string(workspace);
    if (workspace == workspace_) {
      scope_ += "workspace=" + id;
    } else {
      scope_ += " OR (workspace=" + id + " AND epoch<=" + to_string(cutoff) + ")";
    }
    // Repeat the name check under the mount lease. Ancestors can be unnamed.
    const auto rows = db.query("SELECT source_id,cutoff FROM ofs_workspace WHERE workspace=" + id +
                               (workspace == workspace_ ? " AND name=" + hex(name) : ""));
    if (rows.empty()) {
      fail(ESTALE);
    }
    workspace = number(rows.front()[0]);
    cutoff = number(rows.front()[1]);
  }
  scope_ += ")";
}

Node View::stat(Id inode)
{
  auto it = nodes_.find(inode);
  if (it != nodes_.end()) {
    return it->second;
  }
  auto rows = db_.query("SELECT parent,mode,byte_length,mtime_ns,ctime_ns,link_target FROM ofs_inode WHERE " +
                        scope_ + " AND inode=" + to_string(inode) + " ORDER BY epoch DESC LIMIT 1");
  if (rows.empty()) {
    fail(ENOENT);
  }
  const Row &r = rows.front();
  Node node{inode, number(r[0]), static_cast<mode_t>(number(r[1])), number(r[2]),
            std::stoll(r[3]), std::stoll(r[4]), r[5]};
  // Single-writer read-through cache for the metadata needed on every read.
  // No file data or directory trees have to be loaded on mount.
  if (nodes_.size() >= 1024) {
    nodes_.clear();
  }
  nodes_.emplace(inode, node);
  return node;
}

Id View::lookup_id(Id parent, std::string_view name)
{
  if (name == ".") {
    return parent;
  }
  if (name == "..") {
    return stat(parent).parent;
  }
  auto rows = db_.query("SELECT inode FROM ofs_edge WHERE " + scope_ + " AND parent=" + to_string(parent) +
                        " AND name=" + hex(name) + " ORDER BY epoch DESC LIMIT 1");
  return rows.empty() ? 0 : number(rows.front()[0]);
}

Node View::lookup(Id parent, std::string_view name)
{
  const Id found = lookup_id(parent, name);
  if (!found) {
    fail(ENOENT);
  }
  return stat(found);
}

std::vector<Entry> View::entries(Id parent)
{
  auto rows = db_.query("SELECT name,inode FROM ofs_edge WHERE " + scope_ + " AND parent=" +
                        to_string(parent) + " ORDER BY name,epoch DESC");
  std::vector<Entry> result;
  std::string_view previous;
  for (const auto &row : rows) {
    if (row[0] != previous) {
      previous = row[0];
      if (Id inode = number(row[1])) {
        result.push_back({row[0], inode});
      }
    }
  }
  return result;
}

void View::save(Id epoch, const Node &node)
{
  nodes_.erase(node.id);
  db_.query("INSERT INTO ofs_inode VALUES " + inode_values(workspace_, epoch, node) +
            " ON DUPLICATE KEY UPDATE parent=VALUES(parent),mode=VALUES(mode),"
            "byte_length=VALUES(byte_length),mtime_ns=VALUES(mtime_ns),ctime_ns=VALUES(ctime_ns)");
}

void View::link(Id epoch, Id parent, std::string_view name, Id inode)
{
  db_.query("INSERT INTO ofs_edge VALUES " + edge_values(workspace_, epoch, parent, name, inode) +
            " ON DUPLICATE KEY UPDATE inode=VALUES(inode)");
}

static void check_entry(std::string_view name)
{
  if (name.size() > max_name) {
    fail(ENAMETOOLONG);
  }
  if (name.empty() || name == "." || name == ".." || name.find('/') != std::string_view::npos) {
    fail(EINVAL);
  }
}

Node View::create(Id parent, std::string_view name, mode_t mode, std::string target)
{
  check_entry(name);
  if (target.size() > 4095) {
    fail(ENAMETOOLONG);
  }
  Mutation change(db_, workspace_);
  Node dir = stat(parent);
  if (!S_ISDIR(dir.mode)) {
    fail(ENOTDIR);
  }
  if (lookup_id(parent, name)) {
    fail(EEXIST);
  }
  db_.query("UPDATE ofs_workspace SET next_inode=next_inode+1 WHERE workspace=" + to_string(workspace_));
  dir.ctime = dir.mtime = now();
  Node node{change.next, parent, mode, target.size(), dir.mtime, dir.ctime, std::move(target)};
  save(change.epoch, node);
  link(change.epoch, parent, name, node.id);
  save(change.epoch, dir);
  change.commit();
  return node;
}

void View::remove(Id parent, std::string_view name, bool directory)
{
  check_entry(name);
  Mutation change(db_, workspace_);
  const Node node = lookup(parent, name);
  if (directory && !S_ISDIR(node.mode)) {
    fail(ENOTDIR);
  }
  if (!directory && S_ISDIR(node.mode)) {
    fail(EISDIR);
  }
  if (directory && !entries(node.id).empty()) {
    fail(ENOTEMPTY);
  }
  Node dir = stat(parent);
  dir.mtime = dir.ctime = now();
  save(change.epoch, dir);
  // Hide the name without invalidating existing open handles or descendants.
  link(change.epoch, parent, name, 0);
  change.commit();
}

void View::rename(Id parent, std::string_view name, Id dest, std::string_view new_name, bool exclusive)
{
  check_entry(name);
  check_entry(new_name);
  Mutation change(db_, workspace_);
  Node node = lookup(parent, name);
  Node target_dir = stat(dest);
  if (!S_ISDIR(target_dir.mode)) {
    fail(ENOTDIR);
  }
  if (Id victim = lookup_id(dest, new_name)) {
    if (exclusive) {
      fail(EEXIST);
    }
    if (victim == node.id) {
      change.commit();
      return;
    }
    if (S_ISDIR(node.mode) != S_ISDIR(stat(victim).mode)) {
      fail(S_ISDIR(node.mode) ? ENOTDIR : EISDIR);
    }
    if (S_ISDIR(node.mode) && !entries(victim).empty()) {
      fail(ENOTEMPTY);
    }
  }
  if (S_ISDIR(node.mode)) {
    for (Id at = dest; at != root_inode; at = stat(at).parent) {
      if (at == node.id) {
        fail(EINVAL);
      }
    }
  }
  link(change.epoch, parent, name, 0);
  link(change.epoch, dest, new_name, node.id);
  node.parent = dest;
  node.ctime = now();
  save(change.epoch, node);
  target_dir.mtime = target_dir.ctime = node.ctime;
  save(change.epoch, target_dir);
  if (parent != dest) {
    Node old_dir = stat(parent);
    old_dir.mtime = old_dir.ctime = node.ctime;
    save(change.epoch, old_dir);
  }
  change.commit();
}

std::string View::read_range(Id inode, Id offset, size_t length)
{
  std::string result(length, '\0');
  if (!length) {
    return result;
  }
  const Id end = offset + length;
  auto rows = db_.query("SELECT part,payload FROM ofs_block WHERE " + scope_ + " AND inode=" +
                        to_string(inode) + " AND part BETWEEN " + to_string(offset / block_size) +
                        " AND " + to_string((end - 1) / block_size) + " ORDER BY part,epoch DESC");
  Id previous = UINT64_MAX;
  for (const auto &row : rows) {
    Id part = number(row[0]);
    if (part == previous) {
      continue;
    }
    previous = part;
    const Id base = part * block_size;
    const Id from = std::max(offset, base);
    const Id until = std::min(end, base + row[1].size());
    if (until > from) {
      row[1].copy(result.data() + (from - offset), until - from, from - base);
    }
  }
  return result;
}

std::string View::read(Id inode, off_t offset, size_t length)
{
  if (offset < 0) {
    fail(EINVAL);
  }
  const Node node = stat(inode);
  if (!S_ISREG(node.mode)) {
    fail(EISDIR);
  }
  const Id start = offset;
  return start >= node.size ? std::string() : read_range(inode, start, std::min<Id>(length, node.size - start));
}

void View::write(Id inode, off_t offset, std::string_view bytes)
{
  if (offset < 0 || bytes.size() > static_cast<size_t>(std::numeric_limits<off_t>::max() - offset)) {
    fail(EFBIG);
  }
  if (bytes.empty()) {
    return;
  }
  Mutation change(db_, workspace_);
  Node node = stat(inode);
  if (!S_ISREG(node.mode)) {
    fail(EISDIR);
  }
  std::vector<Block> blocks;
  const Id start = offset;
  const Id end = start + bytes.size();
  for (Id base = start - start % block_size; base < end; base += block_size) {
    const Id from = std::max(base, start);
    const Id until = std::min(base + block_size, end);
    const Id old_end = std::min(base + block_size, node.size);
    std::string block;
    if (base < old_end && (from > base || until < old_end)) {
      block = read_range(inode, base, old_end - base);
    }
    block.resize(std::max<Id>(block.size(), until - base), '\0');
    bytes.copy(block.data() + (from - base), until - from, from - start);
    blocks.push_back({workspace_, inode, base / block_size, change.epoch, std::move(block)});
  }
  db_.put_blocks(blocks);
  node.size = std::max(node.size, end);
  node.mtime = node.ctime = now();
  save(change.epoch, node);
  change.commit();
}

void View::resize(Node &node, Id length, Id epoch)
{
  if (!S_ISREG(node.mode)) {
    fail(EISDIR);
  }
  // Shorten the boundary block and mask allocated blocks after EOF, including
  // those inherited from ancestors. Extending again must only expose zeroes.
  if (length < node.size) {
    std::vector<Block> blocks;
    Id first = length / block_size;
    if (Id keep = length % block_size) {
      std::string prefix = read_range(node.id, first * block_size, keep);
      blocks.push_back({workspace_, node.id, first, epoch, std::move(prefix)});
      ++first;
    }
    while (first * block_size < node.size) {
      auto parts = db_.query("SELECT DISTINCT part FROM ofs_block WHERE " + scope_ +
                             " AND inode=" + to_string(node.id) + " AND part>=" + to_string(first) +
                             " ORDER BY part LIMIT 256");
      if (parts.empty()) {
        break;
      }
      for (const auto &row : parts) {
        Id part = number(row[0]);
        blocks.push_back({workspace_, node.id, part, epoch, {}});
        first = part + 1;
      }
      db_.put_blocks(blocks);
      if (parts.size() < 256) {
        break;
      }
    }
    db_.put_blocks(blocks);
  }
  node.size = length;
  node.mtime = now();
}

Node View::setattr(Id inode, const Attributes &attributes)
{
  Mutation change(db_, workspace_);
  Node node = stat(inode);
  if (attributes.size) {
    if (*attributes.size < 0) {
      fail(EINVAL);
    }
    resize(node, *attributes.size, change.epoch);
  }
  if (attributes.mode) {
    node.mode = (node.mode & S_IFMT) | (*attributes.mode & 0777);
  }
  node.ctime = now();
  if (attributes.touch) {
    node.mtime = node.ctime;
  } else if (attributes.mtime) {
    node.mtime = nanos(*attributes.mtime);
  }
  save(change.epoch, node);
  change.commit();
  return node;
}

} // namespace oceanfs
