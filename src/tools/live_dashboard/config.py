"""Local configuration; no shell evaluation or additional Python dependencies."""
import os
from pathlib import Path
import shlex

ROOT = Path(__file__).resolve().parents[3]


def env_file(path):
    values = {}
    if path.is_file():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith('#') and '=' in line:
                key, value = line.removeprefix('export ').split('=', 1)
                values[key.strip()] = value.strip().strip('\"\'')
    return values


def settings(root=ROOT):
    values = env_file(root / '.env')
    values.update(os.environ)
    return values


def docker_defaults(group, root=ROOT):
    if group in ('gateway', 'client', 'monitor', 'rabbitmq'):
        path = root / 'src' / group / 'Dockerfile'
    else:
        path = root / 'src' / 'nodes' / group / 'Dockerfile'
    if not path.is_file():
        return {}
    text = path.read_text().replace('\\\n', ' ')
    values = {}
    for line in text.splitlines():
        if line.startswith('ENV '):
            for token in shlex.split(line[4:]):
                if '=' in token:
                    key, value = token.split('=', 1)
                    values[key] = value
    return values
