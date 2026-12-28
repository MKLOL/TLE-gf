"""Produce hash-checked runtime requirements from the repository's Poetry lock."""
from pathlib import Path
import tomllib

from packaging.markers import Marker
from packaging.utils import canonicalize_name


def applies(spec):
    if isinstance(spec, list):
        return any(applies(choice) for choice in spec)
    if isinstance(spec, dict):
        if spec.get('optional'):
            return False
        if 'markers' in spec:
            return Marker(spec['markers']).evaluate()
    return True


def runtime_packages(project, lock):
    packages = {}
    for entry in lock['package']:
        name = canonicalize_name(entry['name'])
        if name in packages:
            raise ValueError(f'Multiple locked versions of {name} require explicit resolution')
        packages[name] = entry

    pending = [project['tool']['poetry']['dependencies']]
    seen = {'python'}
    while pending:
        for key, spec in pending.pop().items():
            name = canonicalize_name(key)
            if name in seen or not applies(spec):
                continue
            seen.add(name)
            package = packages[name]
            yield package
            pending.append(package.get('dependencies', {}))


def main():
    project = tomllib.loads(Path('pyproject.toml').read_text())
    lock = tomllib.loads(Path('poetry.lock').read_text())
    with open('cairo.txt', 'w') as cairo, open('runtime.txt', 'w') as runtime:
        for package in runtime_packages(project, lock):
            name = package['name']
            hashes = ' '.join(f"--hash={item['hash']}" for item in package['files'])
            print(f"{name}=={package['version']} {hashes}",
                  file=cairo if name == 'pycairo' else runtime)


if __name__ == '__main__':
    main()
