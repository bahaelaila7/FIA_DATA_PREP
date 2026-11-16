"""The cross-validation's command. The code is nimiwae/cli.py (its docstring lists the options); what was decided before D91 runs in
nimiwae70_cv_legacy.py, to which such calls are handed unchanged."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from nimiwae.cli import main

if __name__ == '__main__': main()
