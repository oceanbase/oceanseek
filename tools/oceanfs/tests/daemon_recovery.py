#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Kill only the mount daemons created by this process, then remount both views."""

import ctypes
import errno
import os
from pathlib import Path
import signal
import sys

from verify import Lab, check, fixture


def owned_daemons(lab):
    # The test is a Linux child subreaper, so this list excludes other shells
    # and their mounts. A forked mount inherits its parent's command line.
    children = Path(f'/proc/self/task/{os.getpid()}/children')
    owned = set()
    for pid in children.read_text().split():
        proc = Path('/proc') / pid
        if (proc / 'exe').resolve() != lab.binary:
            continue
        args = (proc / 'cmdline').read_bytes().split(b'\0')
        if args[1] == b'mount' and args[2] in (lab.prefix.encode(), (lab.prefix + '-child').encode()):
            owned.add(int(pid))
    return owned


def kill_owned(lab, pid):
    # A direct child cannot release its PID until this single-threaded test
    # reaps it. Check ownership again just before delivering the signal.
    check(pid in owned_daemons(lab), 'mount daemon is not our child')
    check(os.waitpid(pid, os.WNOHANG) == (0, 0), 'mount exited prematurely')
    os.kill(pid, signal.SIGKILL)
    check(os.waitpid(pid, 0) == (pid, signal.SIGKILL), 'unexpected exit status')


def kill_after_write(lab, pid, path, value):
    # Kill immediately after the kernel reports a successful write. No fsync,
    # close, unmount or subsequent command may make this write durable for us.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        check(os.write(fd, value) == len(value), 'short write')
        kill_owned(lab, pid)
    finally:
        try:
            os.close(fd)
        except OSError as exc:
            # A flush on the now-disconnected mount can fail at close.
            if exc.errno not in (errno.ENOTCONN, errno.EIO):
                raise


def exercise(lab):
    source = lab.base / 'seed'
    fixture(source, 12)
    data = (source / 'roads/data').read_bytes()
    main, child = lab.prefix, lab.prefix + '-child'
    lab.import_project(source, main)
    source.rename(lab.base / 'offline')
    parent, trial = lab.base / 'parent', lab.base / 'trial'
    lab.mount(main, parent)
    check((parent / 'roads/data').read_bytes() == data, 'warm-up')
    owner, = owned_daemons(lab)
    lab.fork(main, child)
    lab.mount(child, trial)
    check((trial / 'roads/data').read_bytes() == data, 'initial snapshot')
    edited = data[:65535] + b'abc' + data[65538:]
    with (trial / 'roads/data').open('r+b', buffering=0) as stream:
        check(os.pwrite(stream.fileno(), b'abc', 65535) == 3, 'short write')
        os.fsync(stream.fileno())
    kill_after_write(lab, owner, parent / 'note', b'parent')
    lab.unmount(parent)
    check(not (trial / 'note').exists(), 'parent write leaked')
    check((trial / 'roads/data').read_bytes() == edited, 'lost child after parent death')
    survivor, = owned_daemons(lab)
    kill_after_write(lab, survivor, trial / 'child', b'alive')
    lab.unmount(trial)
    lab.mount(main, parent)
    lab.mount(child, trial)
    check((parent / 'note').read_bytes() == b'parent' and not (parent / 'child').exists(), 'parent')
    check((parent / 'roads/data').read_bytes() == data, 'parent contents')
    check((trial / 'roads/data').read_bytes() == edited, 'child contents')
    check((trial / 'child').read_bytes() == b'alive' and not (trial / 'note').exists(), 'child')


if __name__ == '__main__':
    # PR_SET_CHILD_SUBREAPER lets us wait for each daemon after the CLI exits.
    check(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, 'cannot adopt mount daemons')
    lab = Lab(sys.argv[1])
    try:
        exercise(lab)
    finally:
        lab.cleanup()
    print('PASS both SIGKILLs with open descriptors, independent child writes and both remounts')
