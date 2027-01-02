// SPDX-License-Identifier: Apache-2.0
#include "store.h"
#include "dispatch.h"

#include <iostream>

int main(int argc, char **argv)
{
  using namespace oceanfs;
  try {
    const std::string_view command = argc > 1 ? argv[1] : "";
    if (command == "mount" && argc == 4) {
      mount_workspace(argv[2], argv[3]);
    } else if (command == "unmount" && argc == 3) {
      unmount_workspace(argv[2]);
    } else if (command == "import" && argc == 4) {
      Database db;
      import_tree(db, argv[2], argv[3]);
    } else if (command == "fork" && argc == 4) {
      if (!try_fork(argv[2], argv[3])) {
        Database db;
        fork_workspace(db, argv[2], argv[3]);
      }
    } else if (command == "list" && argc == 2) {
      Database db;
      list_workspaces(db);
    } else if (command == "drop" && argc == 3) {
      Database db;
      drop(db, argv[2]);
    } else {
      std::cerr << "Usage: oceanfs import DIR NAME | mount NAME DIR | fork SOURCE NAME | "
                   "list | unmount DIR | drop NAME\n";
      return 2;
    }
    return 0;
  } catch (const std::exception &error) {
    std::cerr << "oceanfs: " << error.what() << '\n';
    return 1;
  }
}
