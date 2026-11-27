"""Allow `python -m knmi_extremes` execution."""

from __future__ import annotations

import sys

from knmi_extremes.cli import main

if __name__ == "__main__":
    sys.exit(main())
