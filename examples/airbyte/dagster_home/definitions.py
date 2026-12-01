import sys
from pathlib import Path

repo_root = str(Path(__file__).parent.parent.parent.parent)
if repo_root not in sys.path:
    sys.path.append(repo_root)

from dagster.components import build_component_defs

COMPONENTS_DIR = Path(__file__).parent / "components"

# One external asset per Airbyte stream and one IO manager per connection.
# Loading this asks the Airbyte server named by AIRBYTE_HOST.
defs = build_component_defs(COMPONENTS_DIR)
