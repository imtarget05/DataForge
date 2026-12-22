"""Install a repo-local Jupyter kernel that uses the active Mage interpreter."""
from __future__ import annotations

import json
import sys
from pathlib import Path


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    kernel_dir = root / '.jupyter' / 'kernels' / 'python3'
    kernel_dir.mkdir(parents=True, exist_ok=True)
    spec = {
        'argv': [sys.executable, '-Xfrozen_modules=off', '-m', 'ipykernel_launcher', '-f', '{connection_file}'],
        'display_name': 'DataForge Mage Python',
        'language': 'python',
        'metadata': {'debugger': True},
    }
    (kernel_dir / 'kernel.json').write_text(json.dumps(spec, indent=2) + '\n')
    print(f'Installed repo-local Mage kernel for {sys.executable}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
