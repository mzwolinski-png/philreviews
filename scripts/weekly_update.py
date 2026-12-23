#!/usr/bin/env python3
"""Legacy Crossref-only entry point. Use the same checkpoints as update.py."""
import os
import sys


if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from update import main
    sys.argv.insert(1, "--crossref")
    main()
