"""Backward-compatible entry point for the former landing upload command.

Use ``scripts/ingest_landing.py`` in new runbooks.  This wrapper is retained so
existing local commands do not suddenly stop working.
"""

from ingest_landing import main


if __name__ == "__main__":
    raise SystemExit(main())
