#!/bin/bash
set -eo pipefail
SOURCE_DIR=$(readlink -f "$(dirname "${BASH_SOURCE[0]}")/../..")
DEPLOY_PATH=$(pwd -P)
source "$SOURCE_DIR/tools/deploy/staging.sh"
unset staging_fd
if [[ ${OBD_STAGING_PARENT_FD:-} =~ ^[0-9]+$ && /proc/self/fd/$OBD_STAGING_PARENT_FD -ef $DEPLOY_PATH ]]; then
  staging_fd=$OBD_STAGING_PARENT_FD
fi

# 解析参数
WITH_JAVA=false
BUILD_DIR=""

# 支持环境变量 OB_DO_WITH_JAVA
[[ "$OB_DO_WITH_JAVA" == "1" ]] && WITH_JAVA=true

for arg in "$@"; do
  case $arg in
    --with-java)
      WITH_JAVA=true
      ;;
    *)
      if [[ -z "$BUILD_DIR" ]]; then
        BUILD_DIR=$arg
      fi
      ;;
  esac
done

if [[ -z "$BUILD_DIR" ]]; then
  for candidate in "$SOURCE_DIR"/build_*; do
    case "$candidate" in */build_ccls|*/build_clangd) continue ;; esac
    if [[ -x "$candidate/src/observer/observer" && -x "$candidate/tools/ob_sandbox/ob_sandbox" ]]; then
      BUILD_DIR=$candidate
      break
    fi
  done
  if [[ -z "$BUILD_DIR" ]]; then
    echo "No build containing both observer and ob_sandbox. Run obd.sh build or supply -b BUILD_PATH." >&2
    exit 1
  else
    echo "Choose $BUILD_DIR as build directory of oceanbase."
  fi
fi

for binary in src/observer/observer tools/ob_sandbox/ob_sandbox; do
  if [[ ! -f "$BUILD_DIR/$binary" || ! -x "$BUILD_DIR/$binary" ]]; then
    echo "Required build executable missing or not executable: $BUILD_DIR/$binary" >&2
    exit 1
  fi
done

if [[ ${VER:-} == */* ]]; then
  echo "VER must be a binary directory suffix" >&2
  exit 1
fi
lock_staging -x
stage_dir="$DEPLOY_PATH/.obd-staging"
mkdir -p "$stage_dir"
# Writers hold the directory lock, so these private work dirs belong to stopped writers.
for abandoned in "$stage_dir"/work.*; do
  [[ ! -d "$abandoned" ]] || rm -rf -- "$abandoned"
done
work=$(mktemp -d "$stage_dir/work.XXXXXXXX")
function cleanup {
  local status=$?
  recover_staging || status=1
  rm -rf -- "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
new="$work/new"
BIN_DIR="$new/bin${VER}"
LIB_DIR="$new/lib"
TOOL_DIR="$new/tools"
ETC_DIR="$new/etc"
ICU_ETC_DIR=$ETC_DIR/icu
ADMIN_DIR="$new/admin"

function do_install {
  local src=$1 target=$2 optional=${3:-false}
  if [[ ! -f "$src" ]]; then
    [[ "$optional" == true ]] && return 0
    echo "Required build artifact missing: $src" >&2
    return 1
  fi
  if [[ "$src" == *.la ]]; then
    libtool --mode=install cp "$src" "$target"
  else
    cp -f -- "$src" "$target"
  fi
}

function do_install_java_extensions() (
  set -eo pipefail
  local target_dir="$1/jni_packages"
  local jar_version repo_url="${base_url:-}" profile digest target_rpm work_dir
  jar_version=$(awk '/^java:/ { getline; if ($1 == "jar:") print $2 }' "$SOURCE_DIR/tools/upgrade/deps_compat.yml")
  if [[ -z "$jar_version" ]]; then
    echo "Missing Java extension version in tools/upgrade/deps_compat.yml" >&2
    return 1
  fi
  if [[ -z "$repo_url" ]]; then
    # dep_create.sh records the selected dependency profile's checksum in deps/3rd.
    for profile in "$SOURCE_DIR"/deps/init/*.deps; do
      digest=$(md5sum "$profile")
      if [[ -f "$SOURCE_DIR/deps/3rd/${digest%% *}" ]]; then
        repo_url=$(awk '/^\[target-default\]$/ { active=1; next } /^\[/ { active=0 } active && /^repo=/ { sub(/^repo=/, ""); print; exit }' "$profile")
        break
      fi
    done
  fi
  if [[ -z "$repo_url" ]]; then
    echo "Initialize the repository dependencies with ./build.sh init before installing Java extensions." >&2
    return 1
  fi
  repo_url=${repo_url%/}
  mkdir -p "$target_dir"
  work_dir=$(mktemp -d "$target_dir/.java-extensions.XXXXXX")
  trap 'rm -rf -- "$work_dir"' EXIT
  cd "$work_dir"
  curl -fsSL "$repo_url/" -o index.html
  target_rpm=$(grep -oE 'devdeps-java-extensions-[^"/[:space:]]+\.rpm' index.html |
    awk -v prefix="devdeps-java-extensions-$jar_version-" 'index($0, prefix) == 1' | sort -Vu | tail -1) || true
  if [[ -z "$target_rpm" ]]; then
    echo "No Java extensions RPM for version $jar_version at $repo_url" >&2
    return 1
  fi
  echo "Installing $target_rpm"
  curl -fL "$repo_url/$target_rpm" -o package.rpm
  rpm2cpio package.rpm | cpio -idm --quiet
  cp -a "__PREFIX_REQUIRED__/oceanbase/jni_packages/v$jar_version" "$target_dir/"
  ln -sfn "v$jar_version" "$target_dir/current"
)

mkdir -p "$BIN_DIR" "$LIB_DIR" "$TOOL_DIR" "$ICU_ETC_DIR" "$ADMIN_DIR"
if [ -f "$SOURCE_DIR/deps/oblib/src/lib/compress/liblz4_1.0.la" ]; then
  do_install "$SOURCE_DIR/deps/oblib/src/lib/compress/liblz4_1.0.la" "$LIB_DIR"
  do_install "$SOURCE_DIR/deps/oblib/src/lib/compress/libnone.la" "$LIB_DIR"
  do_install "$SOURCE_DIR/deps/oblib/src/lib/compress/libsnappy_1.0.la" "$LIB_DIR"
  do_install "$SOURCE_DIR/deps/oblib/src/lib/compress/libzlib_1.0.la" "$LIB_DIR"
fi
do_install "$BUILD_DIR/src/observer/observer" "$BIN_DIR/observer"
for file in "$BUILD_DIR"/syspack_release/*; do
  do_install "$file" "$ADMIN_DIR"
done
do_install "$SOURCE_DIR/deps/3rd/usr/local/oceanbase/devtools/bin/llvm-symbolizer" "$TOOL_DIR/"
do_install "$SOURCE_DIR/deps/3rd/usr/local/oceanbase/devtools/lib64/libstdc++.so.6" "$LIB_DIR" true
for file in "$SOURCE_DIR"/tools/timezone*.data; do
  do_install "$file" "$ETC_DIR"
done
do_install "$SOURCE_DIR/tools/icu/icu_folding.dat" "$ICU_ETC_DIR"
do_install "$SOURCE_DIR/deps/oblib/src/lib/profile/obperf" "$TOOL_DIR/" true
do_install "$SOURCE_DIR/deps/3rd/home/admin/oceanbase/bin/obshell" "$BIN_DIR/obshell" true
do_install "$SOURCE_DIR/tools/spatial_reference_systems.data" "$ETC_DIR"


do_install ./usr/lib/oracle/12.2/client64/lib/libclntsh.so.12.1 "$LIB_DIR" true
do_install ./usr/lib/oracle/12.2/client64/lib/libclntsh.so.12.1 "$LIB_DIR/libclntsh.so" true
do_install ./usr/lib/oracle/12.2/client64/lib/libclntshcore.so.12.1 "$LIB_DIR" true
do_install ./usr/lib/oracle/12.2/client64/lib/libnnz12.so "$LIB_DIR" true
do_install ./usr/lib/oracle/12.2/client64/lib/libons.so "$LIB_DIR" true
do_install ./usr/lib/oracle/12.2/client64/lib/libociei.so "$LIB_DIR" true
do_install ./usr/lib/oracle/12.2/client64/lib/libmql1.so "$LIB_DIR" true
do_install ./usr/lib/oracle/12.2/client64/lib/libipc1.so "$LIB_DIR" true

do_install "$SOURCE_DIR/src/pl/external_routine/ob_python_executor.py" "$LIB_DIR" true
do_install "$BUILD_DIR/tools/ob_sandbox/ob_sandbox" "$BIN_DIR/ob_sandbox"

do_install "$SOURCE_DIR/deps/3rd/usr/local/oceanbase/deps/devel/lib/libhdfs.so" "$LIB_DIR" true
# 单体 lib_ob_paimon.so：所有 format/index/fs 工厂已 --whole-archive 重链接进
# 单体并在 dlopen 时自注册，同伴 libpaimon_*.so 不再随 RPM 提供，无需拷贝。
do_install "$SOURCE_DIR/deps/3rd/usr/local/oceanbase/deps/devel/lib64/lib_ob_paimon.so" "$LIB_DIR" true

# 下载 java-extensions jar 到 lib (仅当指定 --with-java 时)
if [[ "$WITH_JAVA" == "true" ]]; then
  do_install_java_extensions "$LIB_DIR"
fi

# Keep unrelated files (for example a manually supplied bin/obproxy). Files
# staged by previous builds are removed if the new build no longer supplies them.
manifest=".obd-staging/managed${VER}"
mkdir -p "$new/.obd-staging" "$work/old"
(cd "$new" && find . \( -type f -o -type l \) -printf '%P\0') > "$work/managed"
cp -- "$work/managed" "$new/$manifest"
{
  cat "$work/managed"
  printf '%s\0' "$manifest"
  if [[ -f "$DEPLOY_PATH/$manifest" ]]; then
    cat "$DEPLOY_PATH/$manifest"
  fi
} | LC_ALL=C sort -zu > "$work/paths"

# Journal original entries before changing any visible file. Moving the prepared
# transaction into pending makes it recoverable on interruption, even SIGKILL.
while IFS= read -r -d '' path; do
  case "$path" in /*|../*|*/../*|*/..|..) echo "Invalid staging path: $path" >&2; exit 1 ;; esac
  mkdir -p -- "$DEPLOY_PATH/${path%/*}" "$work/old/${path%/*}"
  if [[ -e "$DEPLOY_PATH/$path" || -L "$DEPLOY_PATH/$path" ]]; then
    if [[ ! -f "$DEPLOY_PATH/$path" && ! -L "$DEPLOY_PATH/$path" ]]; then
      echo "Cannot replace non-file staging entry: $path" >&2
      exit 1
    fi
    backup_staging_file "$DEPLOY_PATH/$path" "$work/old/$path"
  fi
done < "$work/paths"
mkdir -p -- "$DEPLOY_PATH/debug"
pending="$stage_dir/pending"
mv -T -- "$work" "$pending"
while IFS= read -r -d '' path; do
  if [[ -e "$pending/new/$path" || -L "$pending/new/$path" ]]; then
    mv -Tf -- "$pending/new/$path" "$DEPLOY_PATH/$path"
  else
    rm -f -- "$DEPLOY_PATH/$path"
  fi
done < "$pending/paths"
mv -T -- "$pending" "$work"
