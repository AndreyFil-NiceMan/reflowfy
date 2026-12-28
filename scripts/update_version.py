#!/usr/bin/env python3
"""Set the version of a release: the package's and the Helm chart's, which must match."""

import re
import sys
from pathlib import Path


def update_version(new_version: str):
    init_path = Path("reflowfy/__init__.py")
    if init_path.exists():
        content = init_path.read_text()
        new_content = re.sub(
            r'__version__\s*=\s*"[^"]+"', f'__version__ = "{new_version}"', content
        )
        init_path.write_text(new_content)
        print(f"✅ Updated {init_path} to {new_version}")
    else:
        print(f"❌ Could not find {init_path}")

    chart_path = Path("reflowfy/helm/reflowfy/Chart.yaml")
    if chart_path.exists():
        content = chart_path.read_text()
        content = re.sub(r'appVersion:\s*"[^"]+"', f'appVersion: "{new_version}"', content)
        content = re.sub(
            r'^version:\s*"?[0-9.]+"?', f'version: "{new_version}"', content, flags=re.MULTILINE
        )
        chart_path.write_text(content)
        print(f"✅ Updated {chart_path} to {new_version}")
    else:
        print(f"❌ Could not find {chart_path}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python scripts/update_version.py <new_version>")
        sys.exit(1)

    update_version(sys.argv[1])
