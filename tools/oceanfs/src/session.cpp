// SPDX-License-Identifier: Apache-2.0
#include "mount.h"
#include "dispatch.h"

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <sstream>
#include <sys/file.h>
#include <sys/mount.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

namespace oceanfs {

namespace fs = std::filesystem;
using std::to_string;

static std::string label(Id id)
{
  return "oceanfs-" + to_string(id);
}

// On the single evaluation host, the daemon owns the abstract socket for
// the whole session. Kernel cleanup on exit avoids stale PID or lock files.
class Lease {
public:
  explicit Lease(Id id)
  {
    const auto key = label(id);
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    std::memcpy(address.sun_path + 1, key.data(), key.size());
    fd_ = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    if (fd_ < 0) {
      fail(errno);
    }
    const size_t length = offsetof(sockaddr_un, sun_path) + 1 + key.size();
    if (bind(fd_, reinterpret_cast<sockaddr *>(&address), length) < 0) {
      int error = errno;
      close(fd_);
      fail(error == EADDRINUSE ? EBUSY : error);
    }
  }
  int fd() const { return fd_; }
  ~Lease() { close(fd_); }
  Lease(const Lease &) = delete;
  Lease &operator=(const Lease &) = delete;

private:
  int fd_;
};

static std::string decode_path(std::string_view field)
{
  std::string result;
  for (size_t i = 0; i < field.size(); ++i) {
    if (field[i] == '\\' && i + 3 < field.size()) {
      int value = 0;
      for (size_t end = i + 3; i < end;) {
        char digit = field[++i];
        if (digit < '0' || digit > '7') {
          fail(EIO);
        }
        value = value * 8 + digit - '0';
      }
      result += static_cast<char>(value);
    } else {
      result += field[i];
    }
  }
  return result;
}

struct Mount {
  Id workspace;
  Id mount_id;
};

static std::map<std::string, Mount> mounts()
{
  std::ifstream file("/proc/self/mountinfo");
  if (!file) {
    fail(EIO);
  }
  std::map<std::string, Mount> result;
  std::string line;
  while (std::getline(file, line)) {
    // The fifth field is the escaped mount point. Optional fields end
    // at " - ". Avoid creating a stream and parsing unrelated options.
    std::string_view fields(line);
    for (int i = 0; i < 4; ++i) {
      const auto space = fields.find(' ');
      if (space == fields.npos) fail(EIO);
      fields.remove_prefix(space + 1);
    }
    const auto path = fields.substr(0, fields.find(' '));
    constexpr std::string_view label = " - fuse.oceanfs oceanfs-";
    const auto marker = fields.find(label);
    Id id = 0;
    if (marker != fields.npos) {
      fields.remove_prefix(marker + label.size());
      id = number(fields.substr(0, fields.find(' ')));
    }
    result[decode_path(path)] = {id, number(std::string_view(line).substr(0, line.find(' ')))};
  }
  if (!file.eof()) {
    fail(EIO);
  }
  return result;
}

static std::string quoted_path(std::string_view value)
{
  std::ostringstream out;
  out << '"';
  for (unsigned char c : value) {
    if (c == '\\' || c == '"') {
      out << '\\' << c;
    } else if (c < 32) {
      constexpr char digits[] = "0123456789abcdef";
      out << "\\u00" << digits[c / 16] << digits[c % 16];
    } else {
      out << c;
    }
  }
  out << '"';
  return out.str();
}

void list_workspaces(Database &db)
{
  Rows names;
  try {
    names = db.query("SELECT name,workspace FROM ofs_workspace WHERE name IS NOT NULL ORDER BY name");
  } catch (const SqlError &e) {
    if (e.code != 1146) {
      throw;
    }
  }
  std::map<Id, std::string> paths;
  for (auto &[path, mount] : mounts()) {
    if (mount.workspace) {
      paths[mount.workspace] = path;
    }
  }
  std::cout << '[';
  bool comma = false;
  for (const Row &row : names) {
    auto it = paths.find(number(row[1]));
    bool mounted = it != paths.end();
    std::cout << (comma ? "," : "") << "{\"name\":" << quoted_path(row[0]) << ",\"mounted\":"
              << (mounted ? "true" : "false") << ",\"mountpoint\":"
              << (mounted ? quoted_path(it->second) : "null") << '}';
    comma = true;
  }
  std::cout << "]\n";
}

void drop(Database &db, std::string_view name)
{
  const Id id = find_workspace(db, name);
  Lease lock(id);
  for (const auto &mount : mounts()) {
    if (mount.second.workspace == id) {
      fail(EBUSY);
    }
  }
  drop_workspace(db, id, name);
}

static void run_session(std::string_view name, const fs::path &path, int ready, const Snapshot *snapshot)
{
  Database db;
  const Id id = snapshot ? snapshot->child : find_workspace(db, name);
  std::optional<Lease> lock;
  if (!snapshot) lock.emplace(id);
  View view = snapshot ? View(db, *snapshot) : View(db, id, name);
  if (!S_ISDIR(view.stat(root_inode).mode)) {
    fail(EIO);
  }
  int dir = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_DIRECTORY | O_NOFOLLOW);
  if (dir < 0) {
    fail(errno);
  }
  if (flock(dir, LOCK_EX | LOCK_NB) < 0 || !fs::is_empty(path)) {
    fail(EBUSY);
  }
  for (const auto &item : mounts()) {
    if (item.first == path || item.second.workspace == id) {
      fail(EBUSY);
    }
  }
  std::string option = "-odefault_permissions,subtype=oceanfs,fsname=" + label(id);
  char program[] = "oceanfs";
  char *argv[] = {program, option.data(), nullptr};
  fuse_args args = FUSE_ARGS_INIT(2, argv);
  const auto &ops = operations();
  std::unique_ptr<fuse_session, decltype(&fuse_session_destroy)> session(
      fuse_session_new(&args, &ops, sizeof(ops), &view), fuse_session_destroy);
  fuse_opt_free_args(&args);
  if (!session || fuse_set_signal_handlers(session.get()) != 0) {
    throw std::runtime_error("cannot initialize libfuse3");
  }
  if (fuse_session_mount(session.get(), path.c_str()) != 0) {
    throw std::runtime_error("mount failed, check /dev/fuse and fusermount3");
  }
  close(dir);
  if (::write(ready, "+", 1) == 1) {
    close(ready);
    serve_commands(session.get(), db, view);
  }
  fuse_remove_signal_handlers(session.get());
  fuse_session_unmount(session.get());
}

static void close_inherited(int ready, int lease)
{
#ifdef SYS_close_range
  // Keep the reply channel and optional workspace lease. Close the old
  // session, SQL socket and listener without running parent destructors.
  unsigned first = 3;
  bool done = true;
  for (int keep : {std::min(ready, lease), std::max(ready, lease)}) {
    if (keep < 3) continue;
    if (first < static_cast<unsigned>(keep) && syscall(SYS_close_range, first, keep - 1, 0)) {
      done = false;
      break;
    }
    first = keep + 1;
  }
  if (done && syscall(SYS_close_range, first, ~0U, 0) == 0) return;
#endif
  std::vector<int> inherited;
  for (const auto &item : fs::directory_iterator("/proc/self/fd")) {
    int fd = std::stoi(item.path().filename().string());
    if (fd > 2 && fd != ready && fd != lease) inherited.push_back(fd);
  }
  for (int fd : inherited) close(fd);
}

static void detach(int ready, int lease)
{
  if (setsid() < 0 || chdir("/") < 0) {
    fail(errno);
  }
  close_inherited(ready, lease);
  int nullfd = ::open("/dev/null", O_RDWR);
  if (nullfd < 0) {
    fail(errno);
  }
  for (int fd = 0; fd < 3; ++fd) {
    if (dup2(nullfd, fd) < 0) {
      fail(errno);
    }
  }
  if (nullfd > 2) close(nullfd);
}

static bool successful(pid_t child)
{
  int status = 0;
  while (waitpid(child, &status, 0) < 0) {
    if (errno != EINTR) {
      fail(errno);
    }
  }
  return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

[[noreturn]] static void start_mount(std::string_view name, const fs::path &path, int ready,
                                     const Snapshot *snapshot = nullptr, int lease = -1)
{
  try {
    detach(ready, lease);
    run_session(name, path, ready, snapshot);
    _exit(0);
  } catch (const std::exception &e) {
    auto ignored = ::write(ready, e.what(), std::strlen(e.what()));
    (void)ignored;
    _exit(1);
  }
}

void launch_mount(fuse_session *session, Database &db, Snapshot *pending, std::string_view name,
                  const fs::path &path, int ready)
{
  std::optional<Lease> lock;
  if (pending) {
    const auto id = pending->child;
    const auto key = to_string(id);
    lock.emplace(id);
    // A different process may have dropped/reused the name or already
    // modified the child. Every change creates an inode version. Check the
    // identity and overlay while holding the lease inherited by the child.
    auto rows = db.query("SELECT cutoff FROM ofs_workspace WHERE workspace=" + key +
                         " AND source_id=" + to_string(pending->parent) + " AND name=" + hex(name) +
                         " AND NOT EXISTS(SELECT 1 FROM ofs_inode WHERE workspace=" + key + ")");
    if (rows.empty()) {
      lock.reset();
    } else {
      pending->cutoff = number(rows.front()[0]);
    }
  }
  pid_t pid = fork();
  if (pid < 0) fail(errno);
  if (pid == 0) {
    signal(SIGCHLD, SIG_DFL);
    fuse_remove_signal_handlers(session);
    start_mount(name, path, ready, lock ? pending : nullptr, lock ? lock->fd() : -1);
  }
}

void mount_workspace(std::string_view name, const fs::path &path)
{
  validate_name(name);
  fs::create_directories(path);
  const auto target = fs::canonical(path);
  if (try_mount(name, target)) return;
  int pipe[2];
  if (pipe2(pipe, O_CLOEXEC) < 0) {
    fail(errno);
  }
  // A noninteractive caller can have closed stdin and stdout. Keep the
  // ready pipe outside the descriptors redirected by detach().
  if (pipe[1] < 3) {
    int fd = fcntl(pipe[1], F_DUPFD_CLOEXEC, 3);
    if (fd < 0) fail(errno);
    close(pipe[1]);
    pipe[1] = fd;
  }
  // Fork before opening the SQL connection. Report success only once the
  // kernel mount is live. Propagate startup failures to the invoking shell.
  pid_t child = fork();
  if (child < 0) {
    fail(errno);
  }
  if (child == 0) {
    close(pipe[0]);
    start_mount(name, target, pipe[1]);
  }
  close(pipe[1]);
  char message[1024];
  ssize_t n;
  do {
    n = ::read(pipe[0], message, sizeof(message));
  } while (n < 0 && errno == EINTR);
  close(pipe[0]);
  if (n != 1 || message[0] != '+') {
    successful(child);
    throw std::runtime_error(n > 0 ? std::string(message, n) : "mount process exited");
  }
}

void unmount_workspace(const fs::path &path)
{
  std::error_code error;
  auto target = fs::canonical(path, error);
  if (error) {
    // A daemon that was killed can leave an ENOTCONN mount.
    target = fs::absolute(path).lexically_normal();
  }
  auto current = mounts();
  auto found = current.find(target);
  if (found == current.end() || !found->second.workspace) {
    throw std::runtime_error("expected an OceanFS mount point");
  }
  for (unsigned delay = 2000; umount2(target.c_str(), UMOUNT_NOFOLLOW) < 0; delay *= 2) {
    // A concurrent process launch can briefly inherit an open descriptor
    // until exec. Never force an unmount or retry against a replacement.
    if (errno == EBUSY && delay <= 64000) {
      usleep(delay);
      const auto next = mounts();
      auto at = next.find(target);
      if (at == next.end() || at->second.mount_id != found->second.mount_id ||
          at->second.workspace != found->second.workspace) {
        fail(ESTALE);
      }
      continue;
    }
    if (errno != EPERM) {
      fail(errno);
    }
    pid_t child = fork();
    if (child < 0) {
      fail(errno);
    }
    if (child == 0) {
      execlp("fusermount3", "fusermount3", "-u", "--", target.c_str(), nullptr);
      _exit(1);
    }
    if (!successful(child)) {
      throw std::runtime_error("fusermount3 failed");
    }
    break;
  }
  for (int i = 0; i < 500; ++i) {
    try {
      Lease check(found->second.workspace);
      return;
    } catch (const std::system_error &e) {
      if (e.code().value() != EBUSY) {
        throw;
      }
    }
    usleep(10000);
  }
  fail(ETIMEDOUT);
}

} // namespace oceanfs
