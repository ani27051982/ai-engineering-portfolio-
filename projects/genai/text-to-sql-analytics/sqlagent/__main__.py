# Entry point for python -m sqlagent that runs the command line interface.
#
# Author: Animesh Kumar Dubey

import sys

from .cli import main

sys.exit(main())
