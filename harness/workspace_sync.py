"""Shared entrypoint for marker-preserving transient workspace synchronization."""

import pathlib
import sys

# Direct invocations use the Factory package beside this script.
if not __package__:
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

from factory_runtime.kindex_workspace import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
