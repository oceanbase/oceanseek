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
    // READ COMMITTED sees every fork that finished before the source
    // lock. Do not lock children in reverse drop order. A concurrent
    // uncommitted drop can only cause one conservative epoch advance.
    auto frozen = db.query("SELECT 1 FROM ofs_workspace WHERE source_id=" + to_string(workspace) +
                           " AND cutoff=" + to_string(epoch) + " LIMIT 1");
    if (!frozen.empty()) {
      db.query("UPDATE ofs_workspace SET head=head+1 WHERE workspace=" + to_string(workspace));
      ++epoch;
    }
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

Snapshot View::snapshot(Id child)
{
  return {child, workspace_, 0, scope_, cache_};
}

View::View(Database &db, const Snapshot &snapshot)
    : db_(db), workspace_(snapshot.child), cache_(snapshot.cache)
{
  // Every older ancestor is already constrained below this cutoff.
  scope_ = "(workspace=" + to_string(workspace_) + " OR (" + snapshot.scope +
           " AND epoch<=" + to_string(snapshot.cutoff) + "))";
}

Node View::stat(Id inode)
{
  auto it = cache_->nodes.find(inode);
  if (it != cache_->nodes.end()) {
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
  if (cache_->nodes.size() >= 16384) {
    auto root = cache_->nodes.extract(root_inode);
    cache_->nodes.clear();
    if (root) cache_->nodes.insert(std::move(root));
  }
  cache_->nodes.emplace(inode, node);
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
  auto key = std::make_pair(parent, std::string(name));
  auto it = cache_->names.find(key);
  if (it != cache_->names.end()) return it->second;
  auto rows = db_.query("SELECT inode FROM ofs_edge WHERE " + scope_ + " AND parent=" + to_string(parent) +
                        " AND name=" + hex(name) + " ORDER BY epoch DESC LIMIT 1");
  Id found = rows.empty() ? 0 : number(rows.front()[0]);
  if (cache_->names.size() >= 16384) cache_->names.clear();
  if (found) cache_->names.emplace(std::move(key), found);
  return found;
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
        // A directory walk already resolved each visible edge. Retain it
        // for the following stat/open calls without issuing a second query.
        if (cache_->names.size() < 16384) {
          cache_->names.emplace(std::make_pair(parent, row[0]), inode);
        }
        result.push_back({row[0], inode});
      }
    }
  }
  return result;
}

void View::save(Id epoch, const Node &node)
{
  // A pending fork pins the previous generation. Start empty instead of
  // copying the entire cache on a write to either branch.
  if (!cache_.unique()) cache_ = std::make_shared<ReadCache>();
  cache_->nodes.erase(node.id);
  auto it = cache_->chunks.lower_bound({node.id, 0});
  while (it != cache_->chunks.end() && it->first.first == node.id) {
    cache_->bytes -= it->second.size();
    it = cache_->chunks.erase(it);
  }
  db_.query("INSERT INTO ofs_inode VALUES " + inode_values(workspace_, epoch, node) +
            " ON DUPLICATE KEY UPDATE parent=VALUES(parent),mode=VALUES(mode),"
            "byte_length=VALUES(byte_length),mtime_ns=VALUES(mtime_ns),ctime_ns=VALUES(ctime_ns)");
}

void View::link(Id epoch, Id parent, std::string_view name, Id inode)
{
  if (!cache_.unique()) cache_ = std::make_shared<ReadCache>();
  cache_->names.erase({parent, std::string(name)});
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
  // Apply versions in ascending epoch order. Replacements clear any
  // previously visible tail, including through a zero-length tombstone.
  auto rows = db_.query("SELECT part,payload,patch_offset FROM ofs_block WHERE " + scope_ +
                        " AND inode=" + to_string(inode) + " AND part BETWEEN " +
                        to_string(offset / block_size) + " AND " + to_string((end - 1) / block_size) +
                        " ORDER BY part,epoch");
  for (const auto &row : rows) {
    const Id base = number(row[0]) * block_size;
    const int patch = std::stoi(row[2]);
    if (patch < 0) {
      std::fill(result.begin() + (std::max(offset, base) - offset),
                result.begin() + (std::min(end, base + block_size) - offset), '\0');
    }
    const Id start = base + std::max(0, patch);
    const Id from = std::max(offset, start);
    const Id until = std::min(end, start + row[1].size());
    if (until > from) {
      row[1].copy(result.data() + (from - offset), until - from, from - start);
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
  if (start >= node.size || !length) return {};
  length = std::min<Id>(length, node.size - start);
  auto key = std::make_pair(inode, start);
  auto it = cache_->chunks.find(key);
  if (it != cache_->chunks.end() && it->second.size() >= length) {
    return it->second.substr(0, length);
  }
  auto chunk = read_range(inode, start, length);
  if (cache_->chunks.size() < 16384 && cache_->bytes + length <= 32 * 1024 * 1024 &&
      cache_->chunks.emplace(key, chunk).second) {
    cache_->bytes += length;
  }
  return chunk;
}

// A first partial write to an inherited block needs no ancestor read.
// Coalesce subsequent edits in this epoch into one contiguous span. Any
// gap must retain the inherited bytes. A replacement stays a replacement.
void View::patch(Block &block, size_t offset)
{
  auto rows = db_.query("SELECT patch_offset,payload FROM ofs_block WHERE workspace=" +
                        to_string(workspace_) + " AND inode=" + to_string(block.inode) +
                        " AND part=" + to_string(block.part) + " AND epoch=" + to_string(block.epoch));
  if (rows.empty()) {
    block.patch_offset = static_cast<int>(offset);
    return;
  }
  const int previous = std::stoi(rows[0][0]);
  const size_t begin = std::max(previous, 0);
  const size_t end = begin + rows[0][1].size();
  const size_t left = std::min(begin, offset);
  const size_t right = std::max(end, offset + block.bytes.size());
  std::string merged;
  if (previous < 0) {
    merged = std::move(rows[0][1]);
    merged.resize(right, '\0');
  } else {
    block.patch_offset = static_cast<int>(left);
    merged = read_range(block.inode, block.part * block_size + left, right - left);
  }
  block.bytes.copy(merged.data() + (offset - left), block.bytes.size());
  block.bytes = std::move(merged);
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
    Block block{workspace_, inode, base / block_size, change.epoch,
                std::string(bytes.substr(from - start, until - from))};
    if (from != base || until < std::min(base + block_size, node.size)) {
      patch(block, from - base);
    }
    blocks.push_back(std::move(block));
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
