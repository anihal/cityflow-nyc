"""Driver shim for spark-submit: run.py <module> [args...] imports <module> and calls main(args)."""

import importlib
import sys

if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: run.py <module> [args...]")
    module = importlib.import_module(sys.argv[1])
    result = module.main(sys.argv[2:])
    sys.exit(result if isinstance(result, int) else 0)
