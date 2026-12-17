# Runs the incident_agents command line interface when the package is executed
# as a module.
#
# Author: Animesh Kumar Dubey

import sys

from .cli import main

sys.exit(main())
