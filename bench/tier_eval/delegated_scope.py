#!/usr/bin/env python3
"""CPU experiment only: enable controllers in this dedicated systemd scope.

Execute directly as the sole process of a fresh Delegate=yes user scope. The
scope and its children are disposable; never invoke in an existing cgroup.
"""
import os, pathlib, sys

def main():
    if len(sys.argv) < 2: raise SystemExit('command required')
    relative = pathlib.Path('/proc/self/cgroup').read_text().strip().split(':')[-1]
    parent = pathlib.Path('/sys/fs/cgroup') / relative.lstrip('/')
    if not parent.name.startswith('run-') or not parent.name.endswith('.scope'):
        raise SystemExit('not a transient scope')
    if (parent / 'cgroup.procs').read_text().split() != [str(os.getpid())]:
        raise SystemExit('scope must contain only this process')
    available = set((parent/'cgroup.controllers').read_text().split())
    if not {'memory', 'pids', 'cpu'} <= available: raise SystemExit('controllers unavailable')
    keeper = parent/'tier-supervisor'; keeper.mkdir()
    (keeper/'cgroup.procs').write_text(str(os.getpid()))
    (parent/'cgroup.subtree_control').write_text('+memory +pids +cpu')
    os.environ['TIER_DELEGATED_PARENT'] = str(parent)
    os.execvp(sys.argv[1], sys.argv[1:])

if __name__ == '__main__': main()
