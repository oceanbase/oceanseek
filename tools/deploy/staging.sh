#!/bin/bash

# Every staging reader and writer uses the checkout directory inode for locking.
# The lock file descriptor is closed before invoking OBD, which can start daemons.
function unlock_staging {
  if [[ -n ${staging_fd:-} ]]; then
    exec {staging_fd}<&-
    unset staging_fd
  fi
}

function backup_staging_file {
  cp -a --link -- "$1" "$2" 2>/dev/null || cp -a --reflink=auto -- "$1" "$2"
}

function recover_staging {
  local pending="$DEPLOY_PATH/.obd-staging/pending" path finished
  [[ -d "$pending" ]] || return 0
  while IFS= read -r -d '' path; do
    if [[ -e "$pending/old/$path" || -L "$pending/old/$path" ]]; then
      rm -f -- "$DEPLOY_PATH/$path" &&
        backup_staging_file "$pending/old/$path" "$DEPLOY_PATH/$path" || return 1
    else
      rm -f -- "$DEPLOY_PATH/$path" || return 1
    fi
  done < "$pending/paths"
  # Dropping pending is the commit point, including for rollback.
  finished=$(mktemp -d "$DEPLOY_PATH/.obd-staging/work.XXXXXXXX") &&
    mv -T -- "$pending" "$finished" && rm -rf -- "$finished"
}

function lock_staging {
  local mode=${1:--s}
  if [[ -z ${staging_fd:-} ]]; then
    exec {staging_fd}<"$DEPLOY_PATH" || return 1
    flock "$mode" "$staging_fd" || return 1
  elif [[ "$mode" == -x ]]; then
    flock -x "$staging_fd" || return 1
  fi
  if [[ -d "$DEPLOY_PATH/.obd-staging/pending" ]]; then
    flock -x "$staging_fd" && recover_staging || return 1
    [[ "$mode" == -x ]] || flock -s "$staging_fd" || return 1
  fi
}
