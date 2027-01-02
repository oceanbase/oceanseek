// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <filesystem>
#include <string_view>

struct fuse_session;

namespace oceanfs {

class Database;
class View;
struct Snapshot;

bool try_fork(std::string_view source, std::string_view target);
bool try_mount(std::string_view name, const std::filesystem::path &path);
void serve_commands(fuse_session *session, Database &db, View &view);
void launch_mount(fuse_session *session, Database &db, Snapshot *pending, std::string_view name,
                  const std::filesystem::path &path, int ready);

} // namespace oceanfs
