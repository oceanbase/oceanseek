#!/bin/sh
# Black-box walkthrough of the ten #15 scenarios in a disposable Linux tenant.
# Keep the fixture on failure for inspection. Never recursively remove a mount.
set -eu
: "${OCEANFS_URL:?set OCEANFS_URL to a disposable tenant}"
ofs=$(realpath "${1:-target/debug/oceanfs}")
if [ "$#" -gt 0 ]; then shift; fi
root=$(mktemp -d /tmp/oceanfs.XXXXXXXXXX)
base=${root##*/}
branch=$base-trial
echo "Fixture $root, workspaces $base and $branch"
cd "$root"
export LC_ALL=C

# The fixture has simple names. Include empty directories, symlink targets,
# file sizes and content hashes. Keep diagnostics outside the tree.
manifest() (
    cd "$1"
    find . -type d >"$root/dirs"
    find . -type f >"$root/files"
    sort "$root/dirs"
    sort "$root/files" >"$root/sorted"
    while read -r file; do
        wc -c "$file"
        sha256sum "$file"
    done <"$root/sorted"
    readlink link
)

# CLI list returns a flat JSON array. Match the whole named record.
record() {
    "$ofs" list >listing
    grep -o "{[^{}]*\"name\":\"$1\"[^{}]*}" listing
}

mkdir input input/src input/empty work other trial
printf 'abc\000\377\012' >input/src/small
dd if=/dev/urandom bs=1048576 count=3 of=input/large 2>/dev/null
ln -s src/small input/link
touch input/zero
manifest input >gold
"$ofs" import "$@" input "$base"
mv input original
"$ofs" mount "$base" work
record "$base" | grep -F '"mounted":true'
manifest work >actual
cmp gold actual
echo '1 ok - import integrity'

echo persist >work/note
"$ofs" unmount work
"$ofs" mount "$base" other
test "$(cat other/note)" = persist
unlink other/note
manifest other >actual
cmp gold actual
echo '2 ok - persistence across mount processes'

mkdir other/new
printf '\000\377\012\003' >binary
cp binary other/new/blob
cmp binary other/new/blob
printf '\377\000' >binary
cp binary other/new/blob
cmp binary other/new/blob
echo '3 ok - binary overwrite'

touch other/empty-file
test -f other/empty-file
test ! -s other/empty-file
unlink other/empty-file
ls other >names
if cat other/empty-file 2>/dev/null || grep -qx empty-file names; then exit 1; fi
echo '4 ok - empty files'

echo before >other/add
echo modified >other/src/small
unlink other/zero
manifest other >snapshot
"$ofs" fork "$base" "$branch"
record "$branch" | grep -F '"mounted":false'
echo late >other/late
"$ofs" mount "$branch" trial
manifest trial >actual
cmp snapshot actual
echo '5 ok - initial fork state'
test "$(cat trial/add)" = before
test "$(cat trial/src/small)" = modified
test ! -e trial/zero
echo '6 ok - pre-fork changes'
test ! -e trial/late
echo '7 ok - snapshot timing'

manifest other >parent
echo branch >trial/branch
echo changed >trial/add
unlink trial/new/blob
manifest other >actual
cmp parent actual
echo '8 ok - branch isolation'
manifest trial >child
echo parent >other/parent
echo revised >other/add
unlink other/large
manifest trial >actual
cmp child actual
echo '9 ok - original project isolation'

if "$ofs" drop "$branch" 2>busy; then exit 1; fi
"$ofs" unmount trial
record "$branch" | grep -F '"mounted":false'
"$ofs" mount "$branch" trial
manifest trial >actual
cmp child actual
"$ofs" unmount trial
"$ofs" drop "$branch"
"$ofs" list >listing
if grep -Fq "\"name\":\"$branch\"" listing; then exit 1; fi
"$ofs" fork "$base" "$branch"
"$ofs" mount "$branch" trial
manifest other >parent
manifest trial >actual
cmp parent actual
"$ofs" unmount trial
"$ofs" unmount other
"$ofs" drop "$branch"
"$ofs" drop "$base"
echo '10 ok - branch lifecycle'
