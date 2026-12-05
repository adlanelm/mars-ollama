#!/usr/bin/env python3
"""Enter an already configured owned cgroup before executing a sandbox command."""
import os
import pathlib
import sys

if len(sys.argv) < 3:
    raise SystemExit('usage: scoped_exec.py CGROUP COMMAND [ARG...]')
group = pathlib.Path(sys.argv[1])
(group / 'cgroup.procs').write_text(str(os.getpid()))
os.execvp(sys.argv[2], sys.argv[2:])
