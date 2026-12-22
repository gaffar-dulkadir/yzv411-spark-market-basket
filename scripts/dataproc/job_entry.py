"""
Dataproc entry point: job_entry.py <module> [KEY=VALUE ...] [-- script args]

Sets the KEY=VALUE pairs as environment variables BEFORE the step imports
settings.py, then runs the step module (shipped in the --py-files zip) as __main__.
"""

import os
import runpy
import sys

module, rest = sys.argv[1], sys.argv[2:]
script_args = []
if "--" in rest:
    i = rest.index("--")
    rest, script_args = rest[:i], rest[i + 1:]
for pair in rest:
    key, value = pair.split("=", 1)
    os.environ[key] = value
sys.argv = [module] + script_args
runpy.run_module(module, run_name="__main__", alter_sys=True)
