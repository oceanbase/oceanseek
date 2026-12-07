#!/bin/bash 

BASE_DIR=$(readlink -f "$(dirname "${BASH_SOURCE[0]}")/../..")
DEPLOY_PATH="$BASE_DIR/tools/deploy"
OBSERVER_BIN="$BASE_DIR/tools/deploy/bin/observer"
source "$DEPLOY_PATH/staging.sh" || exit 1
unset staging_fd
shopt -s expand_aliases
tag="latest"
export TELEMETRY_REPORTER="dev"

current_path=$(pwd)
if [[ "$current_path" != "$BASE_DIR/tools/deploy" ]]
then
  echo "Switching basedir to [$BASE_DIR/tools/deploy]..."
  cd "$DEPLOY_PATH" || exit 1
fi

function absolute_path {
  case "$1" in
    "") ;;
    /*) printf '%s\n' "$1" ;;
    *) printf '%s/%s\n' "$current_path" "$1" ;;
  esac
}

function obd_exec() (
  echo -e "\033[32m>>> obd $* \033[0m"
  unlock_staging
  exec "$OBD_BIN" "$@" ${VERBOSE_FLAG:+"$VERBOSE_FLAG"}
)
alias obd="obd_exec"

function variables_prepare {
  if [[ "$(readlink -f "$BASE_DIR"/..)" == "$OB_FLOW_WORK_DIR" ]]
  then
  path=$(readlink -f "$BASE_DIR")
  export task="${path##*/}"
  else
  export task="default"
  fi
  port_gen=$((100*($(id -u)%500)+10000))
  HOST=$(hostname -i)
  DATA_PATH="/data/$(whoami)"
  IPADDRESS="127.0.0.1"
  if [[ -f "$BASE_DIR/.ce" ]]
  then
    export IS_CE=1
    COMPONENT="oceanbase-ce"
  else
    COMPONENT="oceanbase"
  fi
  export LD_LIBRARY_PATH="$DEP_PATH/u01/obclient/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

  OBCLIENT_BIN_ARGS="--obclient-bin=$DEP_PATH/u01/obclient/bin/obclient"
  CLIENT_BIN_ARGS=("$OBCLIENT_BIN_ARGS" "--mysqltest-bin=$DEP_PATH/u01/obclient/bin/mysqltest")

}

function copy_sh {
  local args=()
  [[ -n "$BUILD_PATH" ]] && args+=("$BUILD_PATH")
  [[ "$WITH_JAVA" == "1" ]] && args+=(--with-java)
  lock_staging -x || return 1
  OBD_STAGING_PARENT_FD="$staging_fd" bash copy.sh "${args[@]}"
}

function obd_python {
  PYTHONPATH="$OBD_INSTALL_PRE/usr/obd/lib/site-packages:$DEP_PATH/usr/obd/lib/site-packages${PYTHONPATH:+:$PYTHONPATH}" python3 "$@"
}

function check_mirror_package {
  obd_python - "$@" "$OBD_HOME/.obd/cluster" <<'PY'
import pathlib
import sys
import yaml

action, directory, component, version, digest, clusters = sys.argv[1:]
def load(path):
    with path.open("rb") as stream:
        obj = yaml.safe_load(stream)
    if not isinstance(obj, dict):
        raise ValueError("expected a mapping in %s" % path)
    return obj

try:
    if action == "complete":
        path = pathlib.Path(directory) / ".data"
        data = load(path)
        if data.get("hash") != digest or str(data.get("version")) != version:
            raise ValueError("package hash or version mismatch in %s" % path)
    else:
        root = pathlib.Path(clusters)
        for cluster in root.iterdir() if root.exists() else ():
            record = cluster / ".data"
            if not record.exists():
                continue
            components = load(record).get("components") or {}
            if not isinstance(components, dict):
                raise ValueError("invalid deployment components in %s" % record)
            package = components.get(component) or {}
            if package == digest or isinstance(package, dict) and package.get("hash") == digest:
                raise ValueError("deployment %s references the incomplete package %s; restore its package files and metadata before retrying" % (cluster.name, directory))
except (OSError, ValueError, yaml.YAMLError) as exc:
    sys.exit(str(exc))
PY
}

# OBD 4.7 mirror create -f deletes an existing content-hash directory before
# copying its files again. Running deployments still look up plugins there.
function create_local_mirror() (
  local component=$1 version=$2 repo="$OBD_HOME/.obd/repository/$1/$2"
  local output digest package temp status=0
  [[ "$version" != */* && "$version" != . && "$version" != .. && -n "$version" ]] || return 1
  mkdir -p -- "$repo" || return 1
  exec {mirror_lock}<"$repo" && flock -x "$mirror_lock" || return 1
  local args=(mirror create -n "$component" -p "$DEPLOY_PATH" -V "$version")
  output=$(obd_exec "${args[@]}" 2>&1) || status=$?
  digest=$(awk '$1 == "md5:" {print $2}' <<< "$output")
  if [[ ! $digest =~ ^[[:xdigit:]]{32}$ ]]; then
    printf '%s\n' "$output" >&2
    return 1
  fi
  package="$repo/$digest"
  if (( status )); then
    if [[ "$output" != *"Repository($package) exists"* || ! -d "$package" || -L "$package" ]]; then
      printf '%s\n' "$output" >&2
      return "$status"
    fi
    if [[ ! -s "$package/.data" ]]; then
      # Older forced imports could also have interrupted a deployed package.
      check_mirror_package unused "$package" "$component" "$version" "$digest" || return 1
      output=$(obd_exec "${args[@]}" -f 2>&1) || { printf '%s\n' "$output" >&2; return 1; }
    else
      output=$(printf 'Reuse %s %s from the local repository\nmd5: %s' "$component" "$version" "$digest")
    fi
  fi
  check_mirror_package complete "$package" "$component" "$version" "$digest" || return 1
  # Native OBD tags are symlinks. Update latest only after the package is complete.
  if [[ -e "$repo/$tag" && ! -L "$repo/$tag" ]]; then
    echo "OBD tag is occupied by a non-symlink: $repo/$tag" >&2
    return 1
  fi
  temp=$(mktemp -d "$repo/.obd-tag.XXXXXXXX") || return 1
  trap 'rm -rf -- "$temp"' EXIT
  ln -s -- "$(readlink -f -- "$package")" "$temp/tag" &&
    mv -Tf -- "$temp/tag" "$repo/$tag" || return 1
  printf '%s\n' "$output"
)

function register_local_obproxy {
  lock_staging || return 1
  local info version output
  local version_pattern='obproxy \(OceanBase[^0-9)]*([0-9]+(\.[0-9]+)+)'
  info=$("$DEPLOY_PATH/bin/obproxy" --version 2>&1)
  if [[ ! "$info" =~ $version_pattern ]]; then
    echo "Cannot determine obproxy version from: $info" >&2
    return 1
  fi
  version=${BASH_REMATCH[1]}
  if ! output=$(create_local_mirror obproxy-ce "$version"); then
    printf '%s\n' "$output" >&2
    return 1
  fi
  printf '%s\n' "$output"
  proxy_package_hash=$(awk '$1 == "md5:" { print $2 }' <<< "$output")
  if [[ ! $proxy_package_hash =~ ^[[:xdigit:]]{32}$ ]]; then
    echo "OBD did not return a package hash for obproxy-ce." >&2
    return 1
  fi
}

function mirror_create {
  if [[ -n "$OBSERVER_PATH" ]]; then lock_staging -x; else lock_staging; fi || return 1
  if [[ "$WITH_LOCAL_PROXY" == 1 ]]; then register_local_obproxy || return 1; fi
  # observer mirror create
  if [[ "$OBSERVER_PATH" != "" ]]
  then
    mkdir -p "$DEPLOY_PATH"/{bin,etc,admin} || return 1
    if [[ ! "$OBSERVER_PATH" -ef "$OBSERVER_BIN" ]]; then
      local imported
      imported=$(mktemp "$DEPLOY_PATH/.observer.XXXXXXXX") || return 1
      if ! cp --preserve=mode -- "$OBSERVER_PATH" "$imported" || ! mv -Tf -- "$imported" "$OBSERVER_BIN"; then
        rm -f -- "$imported"
        return 1
      fi
    fi
  fi
  if ! obs_version_info=$("$OBSERVER_BIN" -V 2>&1)
  then
    echo "$obs_version_info" >&2
    return 1
  fi
  if [[ "$obs_version_info" =~ observer\ \(OceanSeek\ ([0-9]+(\.[0-9]+)+)\) ]]; then
    obs_version=${BASH_REMATCH[1]}
    COMPONENT="oceanbase-ce"
    export IS_CE=1
  else
    obs_version=$(echo "$obs_version_info" | grep -Eo "observer \(OceanBase([ _](CE|Lite|SeekDB|seekdb|Database|AI|[.0-9]+))+\)" | grep -Eo '[0-9]+(\.[0-9]+)+' | tail -n1)
    if [[ -z "$obs_version" ]]; then
      echo "Cannot determine observer version from: $obs_version_info" >&2
      return 1
    fi
    if [[ -z "$IS_CE" && "$obs_version_info" =~ OceanBase([[:space:]_]AI)?[[:space:]_]CE ]]; then
      COMPONENT="oceanbase-ce"
      export IS_CE=1
    fi
  fi
  echo "$obs_version_info"
  [[ -f "$BASE_DIR/tools/deploy/obd/.observer_obd_plugin_version" ]] && obs_version=$(cat $BASE_DIR/tools/deploy/obd/.observer_obd_plugin_version)
  if ! obs_mirror_info=$(create_local_mirror "$COMPONENT" "$obs_version")
  then
  echo "$obs_mirror_info"
  echo "create observer mirror failed"
  return 2
  else
  echo "$obs_mirror_info"
  fi
  obs_package_hash=$(echo "$obs_mirror_info"| grep -E '^md5:' | awk '{print $2}')
}



## generate config
function write_config {
  if [[ ! -f "$1" ]]; then
    printf '%s\n' "$2" > "$1" || return 1
    echo "generate yaml config file: $(readlink -f "$1")"
  fi
}

# Keep developer edits to previously generated YAML when switching the local proxy.
function write_proxy_config() (
  local file=$1 tmp
  if [[ -z "$proxy_package_hash" || ! -f "$file" ]]; then
    write_config "$file" "$2"
    return
  fi
  tmp=$(mktemp "$file.XXXXXX") || return 1
  trap 'rm -f -- "$tmp"' EXIT
  if ! awk -v selector="$proxy_selector" '
    /^obproxy-ce:$/ { proxy=1; found++; print; print selector; next }
    /^[^[:space:]#]/ { proxy=0 }
    proxy && /^  tag: latest$/ { next }
    proxy && /^  package_hash: .* # obd.sh --with-local-obproxy$/ { next }
    proxy && /^[[:space:]]+(version|release|tag|package_hash):/ { conflict=1 }
    { print }
    END { if (found != 1 || conflict) exit 1 }
  ' "$file" > "$tmp"; then
    echo "Cannot update the obproxy-ce selection in $file. To deploy this local package, set package_hash to '$proxy_package_hash' in that file. To regenerate it, move it aside and rerun prepare." >&2
    return 1
  fi
  if ! cmp -s "$tmp" "$file"; then
    chmod --reference="$file" "$tmp" && mv -f -- "$tmp" "$file" || return 1
  fi
)

function generate_config {
  app_name=$task.$USER.$HOST

  if [[ ! $port_gen =~ ^[0-9]{1,5}$ ]] || (( 10#$port_gen < 1 || 10#$port_gen > 65530 )); then
    echo "The first deployment port must be between 1 and 65530: $port_gen" >&2
    return 2
  fi
  port_num=$((10#$port_gen))
  mysql_port=$port_num && port_num=$((port_num+1))
  rpc_port=$port_num && port_num=$((port_num+1))
  mysql_port2=$port_num && port_num=$((port_num+1))
  rpc_port2=$port_num && port_num=$((port_num+1))
  listen_port=$port_num && port_num=$((port_num+1))
  prometheus_listen_port=$port_num && port_num=$((port_num+1))
  # Keep the existing ports and reserve separate management ports.
  local obshell_port=$port_num obshell_port2
  if (( obshell_port > 65534 )); then
    obshell_port=$((mysql_port - 2))
  elif (( obshell_port < 1025 )); then
    obshell_port=1025
  fi
  obshell_port2=$((obshell_port + 1))

  base_template=$(cat obd/config.yaml.template) || return 1
  proxy_conf=$(cat obd/obproxy.yaml.template) || return 1
  local proxy_package_hash= proxy_selector=
  if [[ "$WITH_LOCAL_PROXY" == 1 ]]; then
    register_local_obproxy || return 1
    proxy_selector="  package_hash: '$proxy_package_hash' # obd.sh --with-local-obproxy"
  fi
  proxy_conf=${proxy_conf//'{{%% PROXY_PACKAGE %%}}'/$proxy_selector}
  proxy_conf=${proxy_conf//'{{%% TAG %%}}'/$tag}
  proxy_conf=${proxy_conf//'{{%% COMPONENT %%}}'/$COMPONENT}
  proxy_conf=${proxy_conf//'{{%% IPADDRESS %%}}'/$IPADDRESS}
  proxy_conf=${proxy_conf//'{{%% LISTEN_PORT %%}}'/$listen_port}
  proxy_conf=${proxy_conf//'{{%% PROMETHEUS_LISTEN_PORT %%}}'/$prometheus_listen_port}
  proxy_conf=${proxy_conf//'{{%% OBPORXY_HOME_PATH %%}}'/"$DATA_PATH"/obproxy}


  local network_config=
  if [[ "$IPADDRESS" == "127.0.0.1" ]]; then
    network_config="    devname: lo"
  fi
  base_template=${base_template//'{{%% NETWORK_CONFIG %%}}'/$network_config}
  base_template=${base_template//"{{%% COMPONENT %%}}"/$COMPONENT}
  base_template=${base_template//"{{%% TAG %%}}"/$tag}
  base_template=${base_template//"{{%% DEPLOY_PATH %%}}"/$DEPLOY_PATH}
  base_template=${base_template//"{{%% TOOLS_PATH %%}}"/$BASE_DIR/tools}
  base_template=${base_template//"{{%% MINI_SIZE %%}}"/$mem}
  base_template=${base_template//"{{%% APPNAME %%}}"/$app_name}
  base_template=${base_template//"{{%% EXTRA_PARAM %%}}"/}

  # simple.yaml
  SERVERS=$(cat <<-EOF
  servers:
    - name: server1
      ip: $IPADDRESS
  server1:
    mysql_port: $mysql_port
    rpc_port: $rpc_port
    obshell_port: $obshell_port
    home_path: $DATA_PATH/observer1
    zone: zone1
    # The directory for data storage. The default value is home_path/store.
    # data_dir: /data
    # The directory for clog, ilog, and slog. The default value is the same as the data_dir value.
    # redo_dir: /redo
EOF
)
  single_conf=${base_template}
  single_conf=${single_conf//"{{%% SERVERS %%}}"/$SERVERS}
  single_without_proxy_conf=${single_conf//"{{%% PROXY_CONF %%}}"/}
  single_with_proxy_conf=${single_conf//"{{%% PROXY_CONF %%}}"/$proxy_conf}

  write_config single.yaml "$single_without_proxy_conf" || return 1
  write_proxy_config single-with-proxy.yaml "$single_with_proxy_conf" || return 1

  # 2x1
  SERVERS=$(cat <<-EOF
  servers:
    - name: server1
      ip: $IPADDRESS
    - name: server2
      ip: $IPADDRESS
  server1:
    mysql_port: $mysql_port
    rpc_port: $rpc_port
    obshell_port: $obshell_port
    home_path: $DATA_PATH/observer1
    # The directory for data storage. The default value is home_path/store.
    # data_dir: /data
    # The directory for clog, ilog, and slog. The default value is the same as the data_dir value.
    # redo_dir: /redo
    zone: zone1
  server2:
    mysql_port: $mysql_port2
    rpc_port: $rpc_port2
    obshell_port: $obshell_port2
    home_path: $DATA_PATH/observer2
    # The directory for data storage. The default value is home_path/store.
    # data_dir: /data
    # The directory for clog, ilog, and slog. The default value is the same as the data_dir value.
    # redo_dir: /redo
    zone: zone2
EOF
)

  distributed_conf=${base_template}
  distributed_conf=${distributed_conf//"{{%% SERVERS %%}}"/$SERVERS}
  distributed_without_proxy_conf=${distributed_conf//"{{%% PROXY_CONF %%}}"/}
  distributed_with_proxy_conf=${distributed_conf//"{{%% PROXY_CONF %%}}"/$proxy_conf}
  write_config distributed.yaml "$distributed_without_proxy_conf" || return 1
  write_proxy_config distributed-with-proxy.yaml "$distributed_with_proxy_conf"
}

function show_deploy_name {
  echo -e "\e[1m\033[32mDeploy name: $deploy_name \033[0m"
}

function get_deploy_name {
  [[ -z "$deploy_name" ]] || return 0
  if [[ -n "$DEPLOY_NAME" ]]; then
    deploy_name=$DEPLOY_NAME
  elif [[ -n "$YAML_CONF" ]]; then
    deploy_name=${YAML_CONF##*/}
    deploy_name=${deploy_name%.*}
  elif [[ -n "$OB_DO_DEFAULT_DEPLOY_NAME" ]]; then
    deploy_name=$OB_DO_DEFAULT_DEPLOY_NAME
  else
    local clusters=() dir
    local default_file="$OBD_HOME/.obd/.default_deploy"
    for dir in "$OBD_CLUSTER_PATH"/*; do
      [[ -f "$dir/.data" ]] && clusters+=("${dir##*/}")
    done
    if [[ "$OBD_HOME" == "$DEPLOY_PATH" && -s "$default_file" ]]; then
      IFS= read -r deploy_name < "$default_file" || exit 1
    elif [[ "$OBD_HOME" == "$DEPLOY_PATH" && ! -L "$OBD_CLUSTER_PATH" ]] && (( ${#clusters[@]} == 1 )); then
      deploy_name=${clusters[0]}
    else
      printf 'Deploy name is required. Use -n <deploy-name>. Available deployments: %s\n' "${clusters[*]}" >&2
      exit 1
    fi
  fi
  case "$deploy_name" in
    ""|.|..|-*|*/*) echo "Invalid deployment name: $deploy_name" >&2; exit 2 ;;
  esac
  if [[ -z "$DEPLOY_NAME" && -z "$YAML_CONF" && ! -f "$OBD_CLUSTER_PATH/$deploy_name/.data" ]]; then
    echo "Default deployment '$deploy_name' does not exist. Use -n <deploy-name>." >&2
    exit 1
  fi
  show_deploy_name
}

function get_baseurl {
    repo_file=$OBD_HOME/.obd/mirror/remote/taobao.repo
    start=0
    end=$(cat $repo_file | wc -l )
    for line in $(grep -nE "^\[.*\]$" $repo_file)
    do
      num=$(echo "$line" | awk -F ":" '{print $1}')
      [ "$find_section" == "1" ] && end=$num
      is_target_section=$(echo $(echo "$line" | grep -E "\[\s*$repository\s*\]"))
      [ "$is_target_section" != "" ] && start=$num && find_section='1'
    done
    repo_section=$(awk "NR>=$start && NR<=$end" $repo_file)
    baseurl=$(echo "$repo_section" | grep baseurl | awk -F '=' '{print $2}')
}

function get_version_and_release {
    start=0
    end=$(cat $config_yaml | wc -l)
    for line in $(grep -nE '^\S+:' $config_yaml)
    do
      num=$(echo "$line" | awk -F ":" '{print $1}')
      [ "$find_obproxy" == "1" ] && end=$num
      [ "$(echo "$line" | grep obproxy)" != "" ] && start=$num && find_obproxy='1'
    done
    odp_conf=$(awk "NR>=$start && NR<=$end" $config_yaml)
    version=$(echo "$odp_conf" | grep 'version:' | awk '{print $2}')
    release=$(echo "$odp_conf" | grep 'release:' | awk '{print $2}')
    include_file=$(echo "$odp_conf"| grep 'include:'| awk '{print $2}')
    if [[ -f $include_file ]]
    then
      _repo=$(echo $(grep '__mirror_repository_section_name:'  $include_file | awk '{print $2}'))
      [ "$_repo" != "" ] && repository=$_repo 
      version=$(echo $(grep 'version:' $include_file | awk '{print $2}'))
      release=$(echo $(grep 'release:' $include_file | awk '{print $2}'))
    fi
}

function get_obproxy {
    repository="taobao"
    obproxy_mirror_repository=$(echo $(grep '__mirror_repository_section_name' $config_yaml | awk -F':' '{print $2}'))
    [ "$obproxy_mirror_repository" != "" ] && repository=$obproxy_mirror_repository

    get_version_and_release
    get_baseurl
    if [[ "$baseurl" != "" && "$version" != "" && "$release" != "" ]]
    then
      pkg_name="obproxy-$version-$release.x86_64.rpm"
      if [ "$(find $OBD_HOME/.obd/mirror/local -name $pkg_name)" == "" ]
      then
        download_dir=$OBD_HOME/.obd_download
        mkdir -p $download_dir
        wget $baseurl/obproxy/$pkg_name -O "$download_dir/$pkg_name" -o $download_dir/obproxy.down
        obd mirror clone "$download_dir/$pkg_name" && rm -rf $download_dir && return 0
      else
        return 0
      fi
    fi
    obd mirror enable $repository
}

# Check the replacement before destroying its predecessor. OBD 4.7.0 bundles
# PyYAML with its plugins and has no configuration-only cluster deploy command.
function check_replacement_config {
  obd_python - "$1" <<'PY'
import re
import sys
import yaml

class DeploymentLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        # OBD's YAML parser rejects duplicate keys. Inspect explicit keys before
        # PyYAML expands merge keys, which may legally supply an overridden value.
        seen = set()
        for key, _ in node.value:
            if isinstance(key, yaml.ScalarNode):
                if key.value in seen:
                    raise ValueError("duplicate YAML key on line %d" % (key.start_mark.line + 1))
                seen.add(key.value)
        return super().construct_mapping(node, deep=deep)

try:
    with open(sys.argv[1], "rb") as source:
        config = yaml.load(source, Loader=DeploymentLoader)
    if not isinstance(config, dict):
        raise ValueError("expected a mapping of components")
    settings = {"user", "unuse_lib_repository", "auto_create_tenant"}
    components = {k: v for k, v in config.items() if k not in settings and isinstance(v, dict)}
    if not components:
        raise ValueError("no deployment components")
    # ConfigParser._get_server in OBD 4.7 accepts dotted IPv4 and full IPv6.
    octet = r"(?:25[0-5]|2[0-4][0-9]|[01]?[0-9]{1,2})"
    address = re.compile(r"(?:{0}\.){{3}}{0}|(?:[0-9a-fA-F]{{1,4}}:){{7}}[0-9a-fA-F]{{1,4}}".format(octet))
    for name, component in components.items():
        if component.get("style", "default") == "default":
            if not isinstance(component.get("global", {}), dict):
                raise ValueError("component %s has invalid global settings" % name)
            servers = component.get("servers")
            if not isinstance(servers, list) or not servers:
                raise ValueError("component %s has no server list" % name)
            for server in servers:
                ip = server.get("ip") if isinstance(server, dict) else server
                if not isinstance(ip, str) or not address.fullmatch(ip):
                    raise ValueError("component %s has an invalid server IP: %r" % (name, ip))
                server_name = server.get("name", ip) if isinstance(server, dict) else ip
                if not isinstance(server_name, str) or not isinstance(component.get(server_name, {}), dict):
                    raise ValueError("component %s has invalid settings for server %r" % (name, server_name))
except (OSError, ValueError, yaml.YAMLError) as exc:
    sys.exit("Invalid replacement configuration %s: %s" % (sys.argv[1], exc))
PY
}

function deploy_cluster {
  get_deploy_name
  if [[ "$YAML_CONF" != "" ]] 
  then
    config_yaml=$YAML_CONF
  else
    if [[ -f $OBD_CLUSTER_PATH/$deploy_name/tmp_config.yaml && "$(grep config_status $OBD_CLUSTER_PATH/$deploy_name/.data | awk '{print $2}')" != "UNCHNAGE" ]]
    then
      config_yaml=$OBD_CLUSTER_PATH/$deploy_name/tmp_config.yaml
    else
      config_yaml=$OBD_CLUSTER_PATH/$deploy_name/config.yaml
    fi
  fi
  if [[ ! -f "$config_yaml" ]]; then
    echo "Deployment configuration does not exist: $config_yaml" >&2
    return 1
  fi
  local cluster_state="$OBD_CLUSTER_PATH/$deploy_name/.data"
  local replacing=0
  if [[ -f "$cluster_state" ]] && ! grep -Eq '^status: STATUS_(DESTROYED|CONFIGURED)$' "$cluster_state"; then
    check_replacement_config "$config_yaml" || return 1
    replacing=1
  fi
  if [[ "$EXEC_CP" == "1" ]]; then copy_sh || return 1; fi
  mirror_create || return 1
  if grep -q '^obproxy:' "$config_yaml"; then get_obproxy || return 1; fi

  if (( replacing )); then
    local confirm_args=()
    [[ "$NO_CONFIRM" == 1 || "$overwrite_confirmed" == 1 ]] && confirm_args=(--confirm)
    obd cluster destroy "$deploy_name" -f "${confirm_args[@]}" || return 1
    grep -qx 'status: STATUS_DESTROYED' "$cluster_state" || return 1
  fi
  if [[ -f $OBD_CLUSTER_PATH/$deploy_name/inner_config.yaml ]]
  then
    sed -i '/$_deploy_/d' $OBD_CLUSTER_PATH/$deploy_name/inner_config.yaml
  fi
  local yaml_config_args=()
  [[ -z "$YAML_CONF" ]] || yaml_config_args=(-c "$YAML_CONF")
  obd cluster deploy "$deploy_name" -C "${yaml_config_args[@]}" "${deploy_args[@]}" || return 1
  # OBD has synchronized local runtime dependencies; bootstrap only reads the remote install.
  unlock_staging
  printf '%s\n' "$deploy_name" > "$OBD_HOME/.obd/.default_deploy" || return 1
  until obd cluster start "$deploy_name" -f; do
    if [[ "$NO_CONFIRM" == "1" ]] || ! grep -q 'config_status: NEED_REDEPLOY' "$OBD_CLUSTER_PATH/$deploy_name/.data"; then
      return 1
    fi
    read -r -p "Start $deploy_name failed, do you want to edit config and continue?[Y/n]" input || return 1
    case "$input" in
      [Yy]|"") obd cluster edit-config "$deploy_name" || return 1 ;;
      *) return 1 ;;
    esac
  done
  get_init_sql
  if [[ "$NEED_FAST_REBOOT" == "1" ]]
  then
  obd test mysqltest "$deploy_name" $INIT_FLIES --init-only "${CLIENT_BIN_ARGS[@]}" --fast-reboot
  else
  obd test mysqltest "$deploy_name" $INIT_FLIES --init-only "${CLIENT_BIN_ARGS[@]}"
  fi
}

function get_init_sql {
  [[ "$INIT_FLIES" != "" ]] && return
  if [[ "$MINI" == "1" && -f $BASE_DIR/tools/deploy/init.sql ]]
  then
    INIT_FLIES="--init-sql-files=init.sql,init_user.sql|root@mysql|test"
    [ -f init_user_oracle.sql ] && INIT_FLIES="${INIT_FLIES},init_user_oracle.sql|SYS@oracle|SYS"
  fi
}

function start_cluster {
  get_deploy_name
  obd cluster start "$deploy_name" -f "${extra_args[@]}"
}

function stop_cluster {
  get_deploy_name
  obd cluster stop "$deploy_name" "${extra_args[@]}"
}

function restart_cluster {
  get_deploy_name
  obd cluster restart "$deploy_name" "${extra_args[@]}"
}

function upgrade_cluster {
  get_deploy_name
  unlock_staging
  obd cluster upgrade "$deploy_name" "${extra_args[@]}"
}

function destroy_cluster {
  get_deploy_name
  local cluster_dir="$OBD_CLUSTER_PATH/$deploy_name"
  [[ -f "$cluster_dir/.data" ]] || return 1
  if ! grep -qx 'status: STATUS_DESTROYED' "$cluster_dir/.data"; then
    local confirm_args=()
    [[ "$NO_CONFIRM" == "1" ]] && confirm_args=(--confirm)
    obd cluster destroy "$deploy_name" -f "${confirm_args[@]}" "${extra_args[@]}" || return 1
    grep -qx 'status: STATUS_DESTROYED' "$cluster_dir/.data" || return 1
  fi
  if [[ "$RM_CLUSTER" == "1" ]]
  then
    rm -rf -- "$cluster_dir"
  else
    echo "Use --rm to remove deploy $deploy_name dir"
  fi
}

function reinstall_cluster {
  get_deploy_name
  if [[ -z "$obs_package_hash" ]]; then
    echo "OBD did not return a package hash for $COMPONENT" >&2
    return 1
  fi
  obd cluster reinstall "$deploy_name" -c "$COMPONENT" --hash="$obs_package_hash" "${extra_args[@]}"
}

# OBD 4.7.0's interactive plugins discard the child command's success status.
# Update only the known scripts in this checkout's generated OBD plugin cache.
function fix_interactive_plugin() (
  [[ "$OBD_BIN" == "$DEP_PATH/usr/bin/obd" && "$OBD_HOME" == "$DEPLOY_PATH" && "$OBD_INSTALL_PRE" == "$DEP_PATH" ]] || return 0
  local plugin digest replacement actual tmp
  case "$1" in
    sql|sys|mysql|oracle)
      plugin=general/0.1/db_connect.py
      digest=6255b08d07f8a0ca622b6fbcc508ce8f98f519ff6e18b50584ce9a18ac3279a8
      replacement='s/return code == 0/return plugin_context.return_true() if code == 0 else plugin_context.return_false()/'
      ;;
    ssh|less|gdb)
      plugin=commands/0.1/commands.py
      digest=91d112b4f5d0cc5f5b8684ce55dc3daee3fb6c5544d59801248b1b0a4b7909c6
      replacement='s/^        subprocess.call(.*)/        code = subprocess.call(cmd, env=os.environ.copy(), shell=True)\n        return plugin_context.return_true() if code == 0 else plugin_context.return_false()/'
      ;;
    *) return 0 ;;
  esac
  plugin="$OBD_HOME/.obd/plugins/$plugin"
  [[ -f "$plugin" ]] || return 0
  actual=$(sha256sum -- "$plugin") || return 1
  [[ "${actual%% *}" == "$digest" ]] || return 0
  tmp=$(mktemp "$plugin.XXXXXX") || return 1
  trap 'rm -f -- "$tmp"' EXIT
  sed "$replacement" "$plugin" > "$tmp" && chmod --reference="$plugin" "$tmp" && mv -f -- "$tmp" "$plugin"
)

function tool_cmd {
  cmd=$1
  get_deploy_name
  fix_interactive_plugin "$cmd" || return 1
  obd tool command "$deploy_name" $cmd "${extra_args[@]}"
}

function connect {
  get_deploy_name
  fix_interactive_plugin "$command" || return 1
  obd tool db_connect "$deploy_name" "$OBCLIENT_BIN_ARGS" "${extra_args[@]}"
}

function mysqltest {
  get_deploy_name

  if [[ "$NEED_REBOOT" == "1" || "$YAML_CONF" != "" ]]
  then
    deploy_cluster || return 1
  elif [[ "$EXEC_CP" == "1" ]]; then
    copy_sh || return 1
  fi
  unlock_staging
  get_init_sql
  obd test mysqltest "$deploy_name" "${CLIENT_BIN_ARGS[@]}" "${extra_args[@]}" $INIT_FLIES
}

function deploy {
  local overwrite_confirmed=0
  if [[ "$interactive_deploy" == 1 ]]; then
    # OBD's interactive command generates its own configuration and starts the cluster.
    if [[ -n "$YAML_CONF" ]]; then
      echo "--interactive generates its own deployment configuration. Use it without --config." >&2
      return 2
    fi
    local names=()
    if [[ -n "$DEPLOY_NAME" ]]; then
      get_deploy_name
      if [[ -d "$OBD_CLUSTER_PATH/$deploy_name" ]] && ! grep -qsE '^status: STATUS_(DESTROYED|CONFIGURED)$' "$OBD_CLUSTER_PATH/$deploy_name/.data"; then
        echo "Interactive deployment requires a new or destroyed deployment. Use redeploy -n '$deploy_name' to replace this cluster." >&2
        return 1
      fi
      names+=("$deploy_name")
    fi
    obd cluster deploy "${names[@]}" "${deploy_args[@]}"
    return
  fi
  if [[ -z "$YAML_CONF" && -z "$DEPLOY_NAME" ]]
  then
    echo "Use -n to set deploy name, or -c to set the deploy config"
    exit 1
  fi
  get_deploy_name
  if [[ "$NO_CONFIRM" != 1 && "$YAML_CONF" != "" && -d "$OBD_CLUSTER_PATH"/"$deploy_name" ]]
  then
    while true
    do
      read -r -p "Deploy name: $deploy_name already exists. Do you want to OVERWRITE it?[y/n]" input || return 1
      case $input in
        [Yy])
        overwrite_confirmed=1
        break
        ;;
        [Nn])
        exit 1
      esac
    done
  fi
  deploy_cluster
}

function edit {
  get_deploy_name
  obd cluster edit-config "$deploy_name" "${extra_args[@]}" || return 1
  if [[ "$(grep 'config_status: NEED_REDEPLOY' $OBD_CLUSTER_PATH/$deploy_name/.data)" != "" ]]
  then
    echo -e "\e[33mif you need redeploy, please use '$entrance redeploy -n $deploy_name'\e[0m"
  fi
}

function display {
  get_deploy_name
  obd cluster display "$deploy_name" "${extra_args[@]}"
}

function create_tenant {
  get_deploy_name
  obd cluster tenant create $deploy_name "${extra_args[@]}"
}

function drop_tenant {
  get_deploy_name
  obd cluster tenant drop $deploy_name "${extra_args[@]}"
}

function sysbench {
  get_deploy_name
  obd test sysbench $deploy_name "$OBCLIENT_BIN_ARGS" "${extra_args[@]}"
}

function tpch {
  get_deploy_name
  obd test tpch $deploy_name "$OBCLIENT_BIN_ARGS" "${extra_args[@]}"
}

function tpcc {
  get_deploy_name
  obd test tpcc $deploy_name "$OBCLIENT_BIN_ARGS" "${extra_args[@]}"
}

function tpcds {
  get_deploy_name
  obd test tpcds $deploy_name "$OBCLIENT_BIN_ARGS" "${extra_args[@]}"
}

function graph {
  get_deploy_name
  obd tool graph $deploy_name "${extra_args[@]}"
}

function set-config() (
  if (( $# != 2 )) || [[ ! $1 =~ ^[a-zA-Z_][a-zA-Z0-9_]*$ ]]; then
    echo "Usage: $entrance set-config VARIABLE VALUE" >&2
    return 2
  fi
  local config_file="${OB_DO_GLOBAL_CONFIG:-$HOME/.ob_do_global}" tmp
  tmp=$(mktemp "${config_file}.XXXXXX") || return 1
  trap 'rm -f -- "$tmp"' EXIT
  if [[ -e "$config_file" ]]; then
    awk -v prefix="$1=" 'index($0, prefix) != 1' "$config_file" > "$tmp" || return 1
  fi
  printf '%s=%q\n' "$1" "$2" >> "$tmp" || return 1
  mv -f -- "$tmp" "$config_file"
)

function help_info {
  echo """
Usage: $entrance <command> [options]

Available commands:

build [debug|release] [MAKE_OPTIONS]     Initialize dependencies and compile observer and ob_sandbox (default: debug).
test [-n DEPLOY_NAME] [MYSQLTEST_OPTIONS] Run mysqltest against the named deployment.
prepare  [-b BUILD_PATH -p DATA_PATH --ip IP]    Prepare for deployment.
deploy -c YAML_CONF [-n DEPLOY_NAME]     Deploy a cluster by a deploy yaml file. Default deploy name will be the name of yaml file.
redeploy [-c YAML_CONF -n DEPLOY_NAME]   Redeploy cluster.
reinstall [-n DEPLOY_NAME]               Reinstall cluster. (Change bin file, sync libs and restart)
start [-n DEPLOY_NAME]                   Start cluster.
stop [-n DEPLOY_NAME]                    Stop a started cluster.
restart [-n DEPLOY_NAME]                 Restart cluster.
destroy [-n DEPLOY_NAME] [--rm] [-N]     Destroy cluster. --rm removes its record after success. -N confirms destruction.
upgrade [-n DEPLOY_NAME]                 Upgrade cluster.
list [-n DEPLOY_NAME]                    List cluster.
display [-n DEPLOY_NAME]                 Display cluster info.
create_tenant [-n DEPLOY_NAME]           Create tenant.
drop_tenant [-n DEPLOY_NAME]             Drop tenant.
sysbench [-n DEPLOY_NAME]                Run sysbench, use '--help' for more details.
tpch [-n DEPLOY_NAME]                    Run tpch test, use '--help' for more details.
tpcc [-n DEPLOY_NAME]                    Run tpcc test, use '--help' for more details.
mysqltest [-n DEPLOY_NAME]               Run mysqltest, use '--help' for more details.
pid [-n DEPLOY_NAME]                     Get pid list for servers, use '--help' for more details.
ssh [-n DEPLOY_NAME]                     Ssh to target server and change directory to log path, use '--help' for more details.
less [-n DEPLOY_NAME]                    Use command less to the observer.log, use '--help' for more details.
gdb [-n DEPLOY_NAME]                     Use gdb to attch target server, use '--help' for more details.
sql [-n DEPLOY_NAME]                     Connect to target server by root@sys, use '--help' for more details.
sys [-n DEPLOY_NAME]                     Connect to target server by root@sys, use '--help' for more details.
mysql [-n DEPLOY_NAME]                   Connect to target server by root@mysql, use '--help' for more details.
oracle [-n DEPLOY_NAME]                  Connect to target server by SYS@oracle, use '--help' for more details.
set-config VARIABLE VALUE                Set a developer shell configuration variable.

Optional commands for custom OBD distributions: tpcds (obd test tpcds), graph (obd tool graph).

Options:
-V, --version                            Show version of obd.
-c YAML_CONF, --config YAML_CONF         The deploy yaml file.
-n DEPLOY_NAME, --deploy-name DEPLOY_NAME
                                         The name of the deployment.
-v VERBOSE                               Activate verbose output.
-b BUILD_PATH, --build-path BUILD_PATH   The build path of oceanbase. If not specified, it will be chosen in alphabetical order.
-p DATA_PATH, --data-path DATA_PATH      The data path for server deployment, it can be changed in the yaml file.
--ip IPADDRESS                           The ipaddress for server deployment, it can be changed in the yaml file.
--port PORT_BEGIN                        The port starting point. All the ports can be changed in the yaml file.
--with-local-obproxy                     During prepare, register bin/obproxy and pin proxy configs to its package hash.
--with-java                              Install java-extensions during prepare.
--skip-copy                              Skip copy.sh.
--cp                                     Exec copy.sh.
--reboot                                 Redeploy cluster before mysqltest.

"""
}

function main() {
  entrance=${OBD_SH_ENTRANCE:-obd.sh}
  command="$1"
  case "$command" in
    -h|--help) help_info; return ;;
    "") help_info; return 2 ;;
    build)
      shift
      local mode=debug
      case "$1" in
        debug|release) mode="$1"; shift ;;
        -h|--help) echo "Usage: $entrance build [debug|release] [MAKE_OPTIONS]"; return ;;
        ""|-*) ;;
        *) echo "Unknown build mode: $1" >&2; return 2 ;;
      esac
      cd "$BASE_DIR" || return 1
      exec bash ./build.sh "$mode" --init --make observer ob_sandbox "$@"
      ;;
    set-config)
      shift
      if [[ "$1" == --help || "$1" == -h ]]; then
        echo "Usage: $entrance set-config VARIABLE VALUE"
        return
      fi
      set-config "$@"
      return ;;
    test) command=mysqltest ;;
  esac
  source "$DEPLOY_PATH/activate_obd.sh" || return 1
  local deploy_name=
  OBD_CLUSTER_PATH="$OBD_HOME/.obd/cluster"
  variables_prepare
  shift
  extra_args=()
  local deploy_args=() interactive_deploy=0
  while (( $# )); do
    if [[ "$command" == deploy || "$command" == redeploy ]]; then
      # Reject malformed deploy options before touching an existing deployment.
      case "$1" in
        --config=*|--deploy-name=*|--build-path=*|--observer=*)
          set -- "${1%%=*}" "${1#*=}" "${@:2}" ;;
        -c?*) set -- -c "${1#-c}" "${@:2}" ;;
      esac
      case "$1" in
        -c|--config|-n|--deploy-name|-b|--build-path|--observer)
          if [[ -z "$2" || "$2" == -* ]]; then
            echo "Missing value for $1" >&2
            return 2
          fi ;;
        -i|--interactive) interactive_deploy=1; deploy_args+=("$1"); shift; continue ;;
        -f|--force|-C|--clean|-U|--unuselibrepo|--ulp|-A|--auto-create-tenant|--act|--verbose)
          deploy_args+=("$1"); shift; continue ;;
        --) shift; continue ;;
        -h|--help|-v|-N|--cp|--with-java|--with-local-obproxy|--mini|--fast-reboot) ;;
        *) echo "Unknown $command option: $1" >&2; return 2 ;;
      esac
    fi
    case "$1" in
      -c|--config|-n|--deploy-name|-b|--build-path|-p|--data-path|--ip|--port|--observer)
        [[ $# -ge 2 ]] || { echo "Missing value for $1" >&2; return 2; } ;;
    esac
    case "$1" in
      -v ) VERBOSE_FLAG='-v'; set -x; shift ;;
      --with-local-obproxy) WITH_LOCAL_PROXY="1"; shift ;;
      -c | --config )
        if [[ $command == "deploy" || $command == "redeploy" || $command == "mysqltest" ]]
        then
          YAML_CONF="$2"
          shift 2
        else
          extra_args+=("$1")
          shift
        fi
        ;;
      -n | --deploy-name ) DEPLOY_NAME="$2"; shift 2 ;;
      -b | --build-path ) BUILD_PATH="$2"; shift 2 ;;
      -p)
        if [[ $command == prepare ]]; then DATA_PATH="$2"; else extra_args+=("$1" "$2"); fi
        shift 2 ;;
      --data-path ) DATA_PATH="$2"; shift 2 ;;
      -N ) NO_CONFIRM="1"; shift ;;
      --ip ) IPADDRESS="$2"; shift 2 ;;
      --disable-reboot ) DISABLE_REBOOT="1"; extra_args+=("$1"); shift ;;
      --reboot ) NEED_REBOOT="1"; shift ;;
      --fast-reboot ) NEED_FAST_REBOOT="1"; extra_args+=("$1"); shift ;;
      --cp ) EXEC_CP="1"; shift ;;
      --skip-copy ) SKIP_COPY="1"; shift ;;
      --mini) MINI="1"; shift ;;
      --with-java) WITH_JAVA="1"; shift ;;
      --port ) port_gen="$2"; extra_args+=("$1" "$2"); shift 2 ;;
      --observer ) OBSERVER_PATH="$2"; shift 2 ;;
      --rm ) RM_CLUSTER="1"; shift ;;
      -- ) shift; extra_args+=("$@"); break ;;
      "" ) extra_args+=(""); shift ;;
      * ) extra_args+=("$1"); [[ "$1" == "--help" || "$1" == "-h" ]] && HELP="1" ; shift ;;
    esac
  done

  if [[ "$command" == -V || "$command" == --version ]]; then
    obd_exec --version
    return
  fi
  if [[ "$HELP" == 1 ]]; then
    case "$command" in
      prepare) help_info; return ;;
      deploy|redeploy) set -- cluster deploy ;;
      destroy|upgrade|reinstall|start|stop|restart|list|display) set -- cluster "$command" ;;
      edit) set -- cluster edit-config ;;
      create_tenant|drop_tenant) set -- cluster tenant "${command%_tenant}" ;;
      mysqltest|sysbench|tpch|tpcds|tpcc) set -- test "$command" ;;
      sql|sys|mysql|oracle) set -- tool db_connect ;;
      ssh|less|pid|gdb) set -- tool command ;;
      graph) set -- tool graph ;;
      display-trace) set -- display-trace ;;
      *) echo "Unknown command: $command" >&2; return 2 ;;
    esac
    # Dev-mode commands are registered only after OBD devmode is enabled.
  fi
  YAML_CONF=$(absolute_path "$YAML_CONF")
  if [[ -n "$YAML_CONF" && ! -f "$YAML_CONF" ]]; then
    echo "Deployment configuration does not exist: $YAML_CONF" >&2
    return 1
  fi
  DATA_PATH=$(absolute_path "$DATA_PATH")
  BUILD_PATH=$(absolute_path "$BUILD_PATH")
  OBSERVER_PATH=$(absolute_path "$OBSERVER_PATH")

  if [[ "$MINI" == "1" && "$DISABLE_REBOOT" != "1" ]]
  then 
    NEED_REBOOT="1"
  fi
  if [[ ! -x "$OBD_BIN" ]]; then
    echo "OBD executable missing: $OBD_BIN. Initialize dependencies with ./build.sh init." >&2
    return 1
  fi
  local obd_environ="$OBD_HOME/.obd/.obd_environ"
  if ! grep -qs '"OBD_DEV_MODE": "1"' "$obd_environ"; then
    obd devmode enable || return 1
    [[ "$OBD_LOCK_MODE" ]] || obd env set OBD_LOCK_MODE 0 || return 1
  fi
  if [[ "$HELP" == 1 || "$command" == graph || "$command" == tpcds ]]; then
    case "$command" in
      graph) set -- tool graph ;;
      tpcds) set -- test tpcds ;;
    esac
    local usage status=0
    usage=$("$OBD_BIN" "$@" --help 2>&1) || status=$?
    # OBD returns 1 on valid help, and prints the parent's help for an unknown command.
    if [[ "$status" == 1 ]] && awk -v words=" $* " '/^Usage:/ && index($0 " ", words) { found=1 } END { exit !found }' <<< "$usage"; then
      status=0
    fi
    if [[ "$status" != 0 && ( "$command" == graph || "$command" == tpcds ) ]]; then
      echo "The selected OBD ($OBD_BIN) does not provide 'obd $*'." >&2
      return "$status"
    fi
    if [[ "$HELP" == 1 ]]; then
      printf '%s\n' "$usage"
      return "$status"
    fi
  fi
  local deploy_base_dir
  deploy_base_dir=$(sed -n 's/.*"OBD_DEPLOY_BASE_DIR": *"\([^"]*\)".*/\1/p' "$obd_environ")
  if [[ ! -d "$deploy_base_dir" ]]; then
    obd env set OBD_DEPLOY_BASE_DIR "$DEPLOY_PATH" || return 1
  fi
  case $command in
    prepare)
    if [[ -z "$SKIP_COPY" ]]; then copy_sh || return 1; fi
    generate_config
    ;;
    deploy)
    deploy
    ;;
    redeploy)
    deploy
    ;;
    start)
    start_cluster
    ;;
    stop)
    stop_cluster
    ;;
    restart)
    restart_cluster
    ;;
    destroy)
    destroy_cluster
    ;;
    upgrade)
    if [[ "$EXEC_CP" == "1" ]]; then copy_sh || return 1; fi
    mirror_create || exit 1
    upgrade_cluster
    ;;
    mysqltest)
    mysqltest
    ;;
    sql);&
    sys)
    connect 
    ;;
    mysql)
    extra_args=(--tenant mysql "${extra_args[@]}")
    connect
    ;;
    oracle)
    extra_args=(--user SYS --tenant oracle "${extra_args[@]}")
    connect
    ;;
    pid)
    tool_cmd pid
    ;;
    ssh)
    tool_cmd ssh
    ;;
    less)
    tool_cmd less
    ;;
    gdb)
    tool_cmd gdb
    ;;
    reinstall)
    get_deploy_name
    if [[ "$EXEC_CP" == "1" ]]; then copy_sh || return 1; fi
    mirror_create && reinstall_cluster
    ;;
    list)
    obd cluster list "${extra_args[@]}"
    ;;
    edit)
    edit
    ;;
    display)
    display
    ;;
    create_tenant)
    create_tenant
    ;;
    drop_tenant)
    drop_tenant
    ;;
    sysbench)
    sysbench
    ;;
    tpch)
    tpch
    ;;
    tpcc)
    tpcc
    ;;
    tpcds)
    tpcds
    ;;
    graph)
    graph
    ;;
    display-trace)
    obd display-trace "${extra_args[@]}"
    ;;
    *)
    echo "Unknown command: $command"
    help_info
    exit 1
    ;;
  esac
}

main "$@"
