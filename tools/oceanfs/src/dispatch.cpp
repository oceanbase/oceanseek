// SPDX-License-Identifier: Apache-2.0
#include "dispatch.h"
#include "mount.h"

#include <array>
#include <climits>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#ifdef OCEANFS_HAVE_CRYPTO
#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#endif

namespace oceanfs {

namespace {

struct Socket {
  int fd;
  ~Socket() { if (fd >= 0) close(fd); }
};

struct Request {
  char command;
  char name[129];
  char target[PATH_MAX + 1];
  char settings[512];
};

const char *password()
{
  const char *value = getenv("OCEANFS_PASSWORD");
  return value && *value ? value : nullptr;
}

std::string settings()
{
  std::string key;
  // Connector/C can select a different local server for the same host,
  // database and account when MYSQL_UNIX_PORT changes.
  for (auto variable : {"OCEANFS_HOST", "OCEANFS_PORT", "OCEANFS_USER", "OCEANFS_DATABASE",
                        "MYSQL_UNIX_PORT"}) {
    if (const char *s = getenv(variable)) key += s;
    key += '\0';
  }
  key += password() ? '1' : '0';
  return key;
}

// The address distinguishes authentication modes, but never contains
// the password or a password-derived value.
int endpoint(bool server)
{
#ifndef OCEANFS_HAVE_CRYPTO
  if (password()) return -1;
#endif
  if (getenv("OCEANFS_NO_WARM") || getuid() != geteuid() || getgid() != getegid()) {
    return -1;
  }
  struct stat exe{}, ns{};
  if (stat("/proc/self/exe", &exe) || stat("/proc/self/ns/mnt", &ns)) {
    return -1;
  }
  const auto key = settings();
  if (key.size() > sizeof(Request::settings)) return -1;
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  const auto id = std::array<uint64_t, 6>{getuid(), getgid(), exe.st_dev, exe.st_ino,
                                          ns.st_ino, std::hash<std::string>{}(key)};
  constexpr char prefix[] = "\0oceanfs-v1";
  std::memcpy(address.sun_path, prefix, sizeof(prefix));
  std::memcpy(address.sun_path + sizeof(prefix), id.data(), sizeof(id));
  auto *addr = reinterpret_cast<sockaddr *>(&address);
  constexpr auto size = offsetof(sockaddr_un, sun_path) + sizeof(prefix) + sizeof(id);
  int fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  if (fd >= 0 && (server ? (bind(fd, addr, size) || listen(fd, 128)) : connect(fd, addr, size))) {
    close(fd);
    return -1;
  }
  return fd;
}

bool local(int fd)
{
  ucred peer{};
  socklen_t len = sizeof(peer);
  if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) ||
      peer.uid != geteuid() || peer.gid != getegid() || peer.pid <= 0) return false;
  for (auto file : {"/exe", "/ns/mnt"}) {
    struct stat self{}, other{};
    if (stat(("/proc/self" + std::string(file)).c_str(), &self) ||
        stat(("/proc/" + std::to_string(peer.pid) + file).c_str(), &other) ||
        self.st_dev != other.st_dev || self.st_ino != other.st_ino) return false;
  }
  return true;
}

template <typename Packet>
bool receive(int fd, Packet &packet, int timeout_ms)
{
  pollfd event{fd, POLLIN, 0};
  return poll(&event, 1, timeout_ms) == 1 &&
         recv(fd, &packet, sizeof(packet), MSG_TRUNC | MSG_DONTWAIT) == sizeof(packet);
}

// Only exchange a fresh challenge and its response with the verified
// local peer. No command has been sent if this fails, so the CLI can
// fall back to normal database authentication, including after rotation.
bool authenticate(int fd, bool server)
{
#ifdef OCEANFS_HAVE_CRYPTO
  const char *secret = password();
  if (!secret) return true;
  unsigned char challenge[32];
  if (server) {
    if (RAND_bytes(challenge, sizeof(challenge)) != 1 ||
        send(fd, challenge, sizeof(challenge), MSG_NOSIGNAL) != sizeof(challenge)) return false;
  } else if (!receive(fd, challenge, 1500)) {
    return false;
  }

  unsigned char response[32];
  unsigned int size = 0;
  if (!HMAC(EVP_sha256(), secret, static_cast<int>(std::strlen(secret)), challenge,
            sizeof(challenge), response, &size) || size != sizeof(response)) return false;
  if (server) {
    unsigned char supplied[32];
    return receive(fd, supplied, 500) && CRYPTO_memcmp(response, supplied, size) == 0 &&
           send(fd, "Y", 1, MSG_NOSIGNAL) == 1;
  }
  char accepted;
  return send(fd, response, size, MSG_NOSIGNAL) == size &&
         receive(fd, accepted, 1500) && accepted == 'Y';
#else
  (void)fd;
  (void)server;
  return !password();
#endif
}

bool dispatch(char op, std::string_view name, std::string_view target)
{
  Request request{op, {}, {}, {}};
  if (name.size() >= sizeof(request.name) || target.size() >= sizeof(request.target)) {
    return false;
  }
  Socket peer{endpoint(false)};
  if (peer.fd < 0 || !local(peer.fd) || !authenticate(peer.fd, false)) {
    return false;
  }
  const auto key = settings();
  std::memcpy(request.settings, key.data(), key.size());
  std::memcpy(request.name, name.data(), name.size());
  std::memcpy(request.target, target.data(), target.size());
  if (send(peer.fd, &request, sizeof(request), MSG_NOSIGNAL) != sizeof(request)) {
    return false;
  }
  // A delivered request may have committed. Never replay it on a lost reply.
  pollfd response{peer.fd, POLLIN, 0};
  int ready;
  do {
    ready = poll(&response, 1, 90000);
  } while (ready < 0 && errno == EINTR);
  if (ready != 1) throw std::runtime_error("missing reply, check workspace state");
  char reply[1024];
  ssize_t n;
  do {
    n = recv(peer.fd, reply, sizeof(reply), 0);
  } while (n < 0 && errno == EINTR);
  if (n == 1 && reply[0] == '+') {
    return true;
  }
  throw std::runtime_error(n > 0 ? std::string(reply, n) : "mount process exited, check workspace state");
}

// Multiple siblings can pin the same cache. Keep at most one generation
// and bound the number of pending names. Eviction just makes a mount cold.
using Pending = std::map<std::string, Snapshot>;

void handle(int listener, fuse_session *session, Database &db, View &view, Pending &pending)
{
  Socket peer{accept4(listener, nullptr, nullptr, SOCK_CLOEXEC)};
  if (peer.fd < 0 || !local(peer.fd) || !authenticate(peer.fd, true)) {
    return;
  }
  Request request{};
  if (!receive(peer.fd, request, 500) || request.name[128] || request.target[PATH_MAX]) {
    return;
  }
  // The address hash is only for lookup. Match actual settings before use.
  const auto key = settings();
  if (std::memcmp(request.settings, key.data(), key.size()) != 0) return;
  try {
    validate_name(request.name);
    if (request.command == 'f') {
      const auto child = fork_workspace(db, request.name, request.target);
      send(peer.fd, "+", 1, MSG_NOSIGNAL);
      try {
        auto snapshot = view.snapshot(child);
        if (!pending.empty() && pending.begin()->second.cache != snapshot.cache) pending.clear();
        if (pending.size() >= 128) pending.erase(pending.begin());
        pending.insert_or_assign(request.target, std::move(snapshot));
      } catch (const std::bad_alloc &) {
        pending.clear();
      }
    } else if (request.command == 'm' && request.target[0] == '/') {
      auto item = pending.extract(request.name);
      launch_mount(session, db, item.empty() ? nullptr : &item.mapped(), request.name,
                   request.target, peer.fd);
    }
  } catch (const std::exception &error) {
    send(peer.fd, error.what(), std::strlen(error.what()), MSG_NOSIGNAL);
  }
}

} // namespace

bool try_fork(std::string_view source, std::string_view target)
{
  return dispatch('f', source, target);
}

bool try_mount(std::string_view name, const std::filesystem::path &path)
{
  return dispatch('m', name, path.native());
}

void serve_commands(fuse_session *session, Database &db, View &view)
{
  Pending pending;
  Socket listener{endpoint(true)};
  if (listener.fd < 0) {
    fuse_session_loop(session);
    return;
  }
  // Auto-reap finished child mounts even when no more commands arrive.
  // Restore the prior behavior before libfuse runs its unmount helper.
  auto previous = std::signal(SIGCHLD, SIG_IGN);
  pollfd events[] = {{fuse_session_fd(session), POLLIN, 0}, {listener.fd, POLLIN, 0}};
  fuse_buf buffer{};
  while (!fuse_session_exited(session)) {
    if (poll(events, 2, -1) < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (events[0].revents) {
      int n = fuse_session_receive_buf(session, &buffer);
      if (n == -EINTR) continue;
      if (n <= 0) break;
      fuse_session_process_buf(session, &buffer);
    }
    if (events[1].revents & POLLIN) {
      handle(listener.fd, session, db, view, pending);
    }
  }
  if (previous != SIG_ERR) std::signal(SIGCHLD, previous);
  std::free(buffer.mem);
}

} // namespace oceanfs
