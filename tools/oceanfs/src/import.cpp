// SPDX-License-Identifier: Apache-2.0
#include "store.h"

#include <array>
#include <dirent.h>
#include <fcntl.h>
#include <unistd.h>

namespace oceanfs {

using std::to_string;

static void ensure_schema(Database &db)
{
  db.query("CREATE TABLE IF NOT EXISTS ofs_workspace("
           "workspace BIGINT PRIMARY KEY,name VARBINARY(128) UNIQUE,"
           "source_id BIGINT NOT NULL,cutoff BIGINT NOT NULL,head BIGINT NOT NULL,"
           "next_inode BIGINT NOT NULL,INDEX(source_id,cutoff))");
  db.query("CREATE TABLE IF NOT EXISTS ofs_inode("
           "workspace BIGINT NOT NULL,inode BIGINT NOT NULL,epoch BIGINT NOT NULL,"
           "parent BIGINT NOT NULL,mode INT NOT NULL,byte_length BIGINT NOT NULL,"
           "mtime_ns BIGINT NOT NULL,ctime_ns BIGINT NOT NULL,link_target VARBINARY(4096) NOT NULL,"
           "PRIMARY KEY(workspace,inode,epoch))");
  db.query("CREATE TABLE IF NOT EXISTS ofs_edge("
           "workspace BIGINT NOT NULL,parent BIGINT NOT NULL,name VARBINARY(255) NOT NULL,"
           "epoch BIGINT NOT NULL,inode BIGINT NOT NULL,PRIMARY KEY(workspace,parent,name,epoch))");
  db.query("CREATE TABLE IF NOT EXISTS ofs_block("
           "workspace BIGINT NOT NULL,inode BIGINT NOT NULL,part BIGINT NOT NULL,"
           "epoch BIGINT NOT NULL,payload MEDIUMBLOB NOT NULL,patch_offset INT NOT NULL,"
           "PRIMARY KEY(workspace,inode,part,epoch))");
}

class File {
public:
  File(int dir, const char *name, int flags)
      : fd_(openat(dir, name, flags | O_CLOEXEC | O_NOFOLLOW | O_RDONLY | O_NONBLOCK))
  {
    if (fd_ < 0) {
      fail(errno);
    }
  }
  File(const File &) = delete;
  File &operator=(const File &) = delete;
  ~File()
  {
    if (fd_ >= 0) {
      close(fd_);
    }
  }
  int get() const { return fd_; }
  int release()
  {
    int fd = fd_;
    fd_ = -1;
    return fd;
  }

private:
  int fd_;
};

static void verify(int fd, const struct stat &expected)
{
  struct stat st{};
  if (fstat(fd, &st) < 0) {
    fail(errno);
  }
  if (st.st_dev != expected.st_dev || st.st_ino != expected.st_ino ||
      st.st_size != expected.st_size || nanos(st.st_ctim) != nanos(expected.st_ctim)) {
    throw std::runtime_error("the source changed during import");
  }
}

// Bulk inserts target an unnamed workspace. This bounds both memory and
// transaction lifetimes. Publishing one catalog row makes the tree visible.
class Importer {
public:
  Importer(Database &db, Id workspace) : db_(db), workspace_(workspace)
  {
    // Keep the same prepared statement for full batches even with mixed
    // file sizes. Leave space for parameter headers and one final block.
    const auto bytes = number(db.query("SELECT @@max_allowed_packet").at(0).at(0));
    budget_ = std::min<Id>(bytes / 2, 8 * 1024 * 1024);
  }

  Id import(const std::filesystem::path &path)
  {
    visit(AT_FDCWD, path.c_str(), root_inode);
    flush_metadata();
    db_.put_blocks(blocks_);
    return next_;
  }

private:
  void flush_metadata()
  {
    if (!inodes_.empty()) {
      db_.query("INSERT INTO ofs_inode VALUES " + inodes_);
      inodes_.clear();
    }
    if (!edges_.empty()) {
      db_.query("INSERT INTO ofs_edge VALUES " + edges_);
      edges_.clear();
    }
    count_ = 0;
  }

  void read_file(int fd, const Node &node)
  {
    for (Id start = 0; start < node.size; start += block_size) {
      const auto length = std::min<Id>(node.size - start, block_size);
      std::string data(length, '\0');
      for (size_t offset = 0; offset < length;) {
        ssize_t n = ::read(fd, data.data() + offset, length - offset);
        if (n < 0 && errno == EINTR) {
          continue;
        }
        if (n <= 0) {
          fail(n == 0 ? EIO : errno);
        }
        offset += n;
      }
      blocks_.push_back({workspace_, node.id, start / block_size, 1, std::move(data)});
      bytes_ += length;
      if (blocks_.size() >= 128 || bytes_ >= budget_) {
        db_.put_blocks(blocks_);
        bytes_ = 0;
      }
    }
  }

  struct DirCloser {
    void operator()(DIR *dir) const { closedir(dir); }
  };

  void visit(int dir, const char *name, Id parent)
  {
    struct stat st{};
    if (fstatat(dir, name, &st, AT_SYMLINK_NOFOLLOW) != 0) {
      fail(errno);
    }
    if (next_ == root_inode && !S_ISDIR(st.st_mode)) {
      fail(ENOTDIR);
    }
    Node node{next_++, parent, st.st_mode & (S_IFMT | 0777), 0, nanos(st.st_mtim), nanos(st.st_ctim), {}};
    if (S_ISDIR(st.st_mode)) {
      node.mode |= S_IRWXU;
      File file(dir, name, O_DIRECTORY);
      verify(file.get(), st);
      std::unique_ptr<DIR, DirCloser> folder(fdopendir(file.get()));
      if (!folder) {
        fail(errno);
      }
      int fd = file.release();
      for (;;) {
        errno = 0;
        auto *child = readdir(folder.get());
        if (!child) {
          if (errno) {
            fail(errno);
          }
          break;
        }
        std::string_view entry(child->d_name);
        if (entry != "." && entry != "..") {
          if (entry.size() > max_name) {
            fail(ENAMETOOLONG);
          }
          visit(fd, child->d_name, node.id);
        }
      }
      verify(fd, st);
    } else if (S_ISREG(st.st_mode)) {
      node.mode |= S_IRUSR | S_IWUSR;
      node.size = st.st_size;
      File file(dir, name, 0);
      verify(file.get(), st);
      read_file(file.get(), node);
      verify(file.get(), st);
    } else if (S_ISLNK(st.st_mode)) {
      std::array<char, 4096> target;
      auto len = readlinkat(dir, name, target.data(), target.size());
      if (len < 0) {
        fail(errno);
      }
      if (static_cast<size_t>(len) == target.size()) {
        fail(ENAMETOOLONG);
      }
      node.target.assign(target.data(), len);
      node.size = len;
    } else {
      throw std::runtime_error("only directories, regular files and symbolic links can be imported");
    }
    if (!inodes_.empty()) {
      inodes_ += ",";
    }
    inodes_ += inode_values(workspace_, 1, node);
    if (node.id != root_inode) {
      if (!edges_.empty()) {
        edges_ += ",";
      }
      edges_ += edge_values(workspace_, 1, node.parent, name, node.id);
    }
    if (++count_ >= 512 || inodes_.size() >= budget_ || edges_.size() >= budget_) {
      flush_metadata();
    }
  }

  Database &db_;
  Id workspace_;
  Id next_ = root_inode;
  std::string inodes_;
  std::string edges_;
  size_t count_ = 0;
  size_t budget_;
  size_t bytes_ = 0;
  std::vector<Block> blocks_;
};

void import_tree(Database &db, const std::filesystem::path &source, std::string_view name)
{
  validate_name(name);
  ensure_schema(db);
  if (!db.query("SELECT workspace FROM ofs_workspace WHERE name=" + hex(name)).empty()) {
    fail(EEXIST);
  }
  const Id id = random_id();
  db.query("INSERT INTO ofs_workspace VALUES (" + to_string(id) + ",NULL,0,0,1,2)");
  try {
    const Id next = Importer(db, id).import(source);
    db.query("UPDATE ofs_workspace SET name=" + hex(name) + ",next_inode=" + to_string(next) +
             " WHERE workspace=" + to_string(id));
  } catch (...) {
    // A lost response to the publish step may hide a successful commit.
    // Only ever purge the unpublished, childless staging tree.
    try {
      Transaction tx(db);
      if (!db.query("SELECT workspace FROM ofs_workspace WHERE workspace=" + to_string(id) +
                    " AND name IS NULL FOR UPDATE").empty() &&
          db.query("SELECT workspace FROM ofs_workspace WHERE source_id=" + to_string(id) + " LIMIT 1").empty()) {
        purge_rows(db, id);
      }
      tx.commit();
    } catch (...) {
      // Keep the original failure. A dead connection leaves invisible staging data.
    }
    throw;
  }
}

} // namespace oceanfs
