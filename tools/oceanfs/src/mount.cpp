// SPDX-License-Identifier: Apache-2.0
#include "mount.h"

#include <linux/fs.h>
#include <sys/statvfs.h>
#include <unistd.h>

namespace oceanfs {

static timespec unpack(int64_t ns)
{
  constexpr int64_t second = 1000000000;
  const auto remainder = ns % second;
  return {ns / second - (remainder < 0), remainder < 0 ? remainder + second : remainder};
}

static struct stat attributes(const Node &node)
{
  struct stat st{};
  st.st_ino = node.id;
  st.st_mode = node.mode;
  st.st_uid = getuid();
  st.st_gid = getgid();
  st.st_size = node.size;
  st.st_nlink = 1;
  st.st_blksize = block_size;
  st.st_blocks = (node.size + 511) / 512;
  st.st_atim = st.st_mtim = unpack(node.mtime);
  st.st_ctim = unpack(node.ctime);
  return st;
}

static fuse_entry_param entry(const Node &node)
{
  fuse_entry_param result{};
  result.ino = node.id;
  result.attr = attributes(node);
  result.entry_timeout = 1;
  result.attr_timeout = 1;
  return result;
}

template <typename Callback>
static void serve(fuse_req_t request, Callback callback) noexcept
{
  try {
    callback(*static_cast<View *>(fuse_req_userdata(request)));
  } catch (const std::system_error &e) {
    fuse_reply_err(request, e.code().value());
  } catch (const std::bad_alloc &) {
    fuse_reply_err(request, ENOMEM);
  } catch (...) {
    fuse_reply_err(request, EIO);
  }
}

static void lookup(fuse_req_t req, fuse_ino_t parent, const char *name)
{
  serve(req, [&](View &view) {
    auto result = entry(view.lookup(parent, name));
    fuse_reply_entry(req, &result);
  });
}

static void getattr(fuse_req_t req, fuse_ino_t inode, fuse_file_info *)
{
  serve(req, [&](View &view) {
    auto st = attributes(view.stat(inode));
    fuse_reply_attr(req, &st, 1);
  });
}

static void setattr(fuse_req_t req, fuse_ino_t inode, struct stat *attr, int flags, fuse_file_info *)
{
  serve(req, [&](View &view) {
    if (((flags & FUSE_SET_ATTR_UID) && attr->st_uid != getuid()) ||
        ((flags & FUSE_SET_ATTR_GID) && attr->st_gid != getgid())) {
      fail(EPERM);
    }
    Attributes changes{flags & FUSE_SET_ATTR_MODE ? &attr->st_mode : nullptr,
                       flags & FUSE_SET_ATTR_SIZE ? &attr->st_size : nullptr,
                       flags & FUSE_SET_ATTR_MTIME ? &attr->st_mtim : nullptr,
                       (flags & FUSE_SET_ATTR_MTIME_NOW) != 0};
    auto result = attributes(view.setattr(inode, changes));
    fuse_reply_attr(req, &result, 1);
  });
}

static void symlink(fuse_req_t req, const char *target, fuse_ino_t parent, const char *name)
{
  serve(req, [&](View &view) {
    auto result = entry(view.create(parent, name, S_IFLNK | 0777, target));
    fuse_reply_entry(req, &result);
  });
}

static void readlink(fuse_req_t req, fuse_ino_t inode)
{
  serve(req, [&](View &view) {
    auto node = view.stat(inode);
    if (!S_ISLNK(node.mode)) {
      fail(EINVAL);
    }
    fuse_reply_readlink(req, node.target.c_str());
  });
}

static void open(fuse_req_t req, fuse_ino_t, fuse_file_info *file)
{
  // No writeback across the fork boundary. The kernel already applied
  // default_permissions and handles truncation via setattr.
  file->direct_io = 1;
  fuse_reply_open(req, file);
}

static void read(fuse_req_t req, fuse_ino_t inode, size_t size, off_t offset, fuse_file_info *)
{
  serve(req, [&](View &view) {
    const auto data = view.read(inode, offset, size);
    fuse_reply_buf(req, data.data(), data.size());
  });
}

static void write(fuse_req_t req, fuse_ino_t inode, const char *data, size_t size, off_t offset, fuse_file_info *)
{
  serve(req, [&](View &view) {
    view.write(inode, offset, std::string_view(data, size));
    fuse_reply_write(req, size);
  });
}

static void create(fuse_req_t req, fuse_ino_t parent, const char *name, mode_t mode, fuse_file_info *file)
{
  serve(req, [&](View &view) {
    auto result = entry(view.create(parent, name, S_IFREG | (mode & 0777)));
    file->direct_io = 1;
    fuse_reply_create(req, &result, file);
  });
}

static void mkdir(fuse_req_t req, fuse_ino_t parent, const char *name, mode_t mode)
{
  serve(req, [&](View &view) {
    auto result = entry(view.create(parent, name, S_IFDIR | (mode & 0777)));
    fuse_reply_entry(req, &result);
  });
}

static void unlink(fuse_req_t req, fuse_ino_t parent, const char *name)
{
  serve(req, [&](View &view) {
    view.remove(parent, name, false);
    fuse_reply_err(req, 0);
  });
}

static void rmdir(fuse_req_t req, fuse_ino_t parent, const char *name)
{
  serve(req, [&](View &view) {
    view.remove(parent, name, true);
    fuse_reply_err(req, 0);
  });
}

static void rename(fuse_req_t req, fuse_ino_t parent, const char *name, fuse_ino_t dest,
                   const char *new_name, unsigned flags)
{
  serve(req, [&](View &view) {
    if (flags & ~RENAME_NOREPLACE) {
      fail(EINVAL);
    }
    view.rename(parent, name, dest, new_name, flags & RENAME_NOREPLACE);
    fuse_reply_err(req, 0);
  });
}

using Directory = std::vector<Entry>;

static void opendir(fuse_req_t req, fuse_ino_t parent, fuse_file_info *file)
{
  serve(req, [&](View &view) {
    auto node = view.stat(parent);
    auto dir = std::make_unique<Directory>(view.entries(parent));
    dir->push_back({".", node.id});
    dir->push_back({"..", node.parent});
    file->fh = reinterpret_cast<uintptr_t>(dir.get());
    if (fuse_reply_open(req, file) == 0) {
      dir.release();
    }
  });
}

static void readdir(fuse_req_t req, fuse_ino_t, size_t size, off_t offset, fuse_file_info *file)
{
  serve(req, [&](View &) {
    const Directory &dir = *reinterpret_cast<Directory *>(file->fh);
    std::vector<char> buffer(size);
    size_t used = 0;
    for (size_t i = offset; i < dir.size(); ++i) {
      struct stat st{};
      st.st_ino = dir[i].inode;
      size_t n = fuse_add_direntry(req, buffer.data() + used, size - used, dir[i].name.c_str(), &st, i + 1);
      if (n > size - used) {
        break;
      }
      used += n;
    }
    fuse_reply_buf(req, buffer.data(), used);
  });
}

static void statfs(fuse_req_t req, fuse_ino_t)
{
  struct statvfs info{};
  info.f_bsize = info.f_frsize = block_size;
  info.f_namemax = max_name;
  fuse_reply_statfs(req, &info);
}

const fuse_lowlevel_ops &operations()
{
  static const fuse_lowlevel_ops callbacks = [] {
    fuse_lowlevel_ops ops{};
    ops.init = [](void *, fuse_conn_info *conn) {
      conn->want &= ~(FUSE_CAP_ATOMIC_O_TRUNC | FUSE_CAP_WRITEBACK_CACHE);
    };
    ops.lookup = lookup;
    ops.forget = [](fuse_req_t req, fuse_ino_t, uint64_t) { fuse_reply_none(req); };
    ops.getattr = getattr;
    ops.setattr = setattr;
    ops.readlink = readlink;
    ops.mkdir = mkdir;
    ops.unlink = unlink;
    ops.rmdir = rmdir;
    ops.symlink = symlink;
    ops.rename = rename;
    ops.open = open;
    ops.read = read;
    ops.write = write;
    ops.create = create;
    // Every write is committed before it is acknowledged.
    ops.release = ops.flush = [](fuse_req_t req, fuse_ino_t, fuse_file_info *) { fuse_reply_err(req, 0); };
    ops.fsyncdir = ops.fsync = [](fuse_req_t req, fuse_ino_t, int, fuse_file_info *) { fuse_reply_err(req, 0); };
    ops.opendir = opendir;
    ops.readdir = readdir;
    ops.releasedir = [](fuse_req_t req, fuse_ino_t, fuse_file_info *file) {
      delete reinterpret_cast<Directory *>(file->fh);
      fuse_reply_err(req, 0);
    };
    ops.statfs = statfs;
    return ops;
  }();
  return callbacks;
}

} // namespace oceanfs
