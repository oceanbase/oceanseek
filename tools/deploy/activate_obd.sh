#!/bin/bash
DIR=$(readlink -f "$(dirname "${BASH_SOURCE[0]}")/../..")
OB_DO_GLOBAL_CONFIG=${OB_DO_GLOBAL_CONFIG:-~/.ob_do_global}
[[ -f $OB_DO_GLOBAL_CONFIG ]] && source "$OB_DO_GLOBAL_CONFIG"
export DEPLOY_PATH=$DIR/tools/deploy
export OBD_FORCE_UPDATE_PLUGINS=1
if grep -q 'dep_create.sh' "$DIR/build.sh"
then
    export DEP_PATH=$DIR/deps/3rd
else
    export DEP_PATH=$DIR/rpm/.dep_create/var
fi
export OBD_BIN=${_OBD_BIN:-$DEP_PATH/usr/bin/obd}
export PATH=$DEP_PATH/usr/bin/:$PATH
alias obd="${OBD_BIN}"
export OBD_HOME=${_OBD_HOME:-$DIR/tools/deploy}
export OBD_INSTALL_PRE=${_OBD_INSTALL_PRE:-$DEP_PATH} 
export OBD_PORT_GEN=$((100*($(id -u)%500)+10000))

if [[ -n "${_OBD_PROFILE:-}" ]]; then
    source "$_OBD_PROFILE" || return 1
fi

if [[ -f "$OBD_INSTALL_PRE/etc/profile.d/obd.sh" ]]
then
  source "$OBD_INSTALL_PRE/etc/profile.d/obd.sh"
fi
if [[ "${OB_DO_NO_GLOBAL_CLUSTER:-0}" == "0" ]]; then
    obd_dev=${OBD_HOME_GLOBAL:-~/.obd_dev}
    mkdir -p "$obd_dev/cluster" "$OBD_HOME/.obd" || return 1
    if [[ ! -d "$OBD_HOME/.obd/cluster" ]]; then
        ln -fs "$obd_dev/cluster" "$OBD_HOME/.obd/" || return 1
    fi
fi

if [ -n "$BASH_VERSION" ]; then
    complete -F _obd_sh_complete_func ./obd.sh ./tools/deploy/obd.sh
fi

function _obd_sh_complete_func {
    local cur="${COMP_WORDS[COMP_CWORD]}" prev="${COMP_WORDS[COMP_CWORD-1]}" entry
    COMPREPLY=()
    if (( COMP_CWORD == 1 )); then
        mapfile -t COMPREPLY < <(compgen -W 'build test prepare deploy redeploy reinstall start stop restart destroy upgrade mysqltest pid ssh less gdb sql mysql oracle edit list sys display create_tenant drop_tenant sysbench tpch tpcc display-trace set-config' -- "$cur")
    elif [[ $prev == build ]]; then
        mapfile -t COMPREPLY < <(compgen -W 'debug release' -- "$cur")
    else
        case "$prev" in
          -b|--build-path|-p|--data-path)
            compopt -o filenames
            mapfile -t COMPREPLY < <(compgen -d -- "$cur") ;;
          -c|--config)
            compopt -o filenames
            while IFS= read -r entry; do
                [[ -d "$entry" || "$entry" == *.yaml || "$entry" == *.yml ]] && COMPREPLY+=("$entry")
            done < <(compgen -f -- "$cur") ;;
          -n|--deploy-name)
            for entry in "$OBD_HOME"/.obd/cluster/"$cur"*; do
                [[ -d "$entry" ]] && COMPREPLY+=("${entry##*/}")
            done ;;
        esac
    fi
    return 0
}
