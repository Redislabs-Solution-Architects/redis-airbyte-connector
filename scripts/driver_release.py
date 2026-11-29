#!/usr/bin/env python3
"""Pin the latest stable Redis ADBC release and the connector version that ships it.

Connector releases match the driver: Redis ADBC vX.Y.Z is released as connector X.Y.Z.
Without --dry-run the working tree is rewritten in place; nothing is committed or pushed.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
UPSTREAM = 'redis/redis-adbc-driver'
STABLE_TAG = re.compile(r'v\d+\.\d+\.\d+')
# Files carrying the connector version: package, Docker labels, catalog metadata, examples and image defaults.
VERSION_FILES = (
    'pyproject.toml', 'Dockerfile', 'README.md',
    'connectors/source-redis-adbc/metadata.yaml', 'connectors/destination-redis-adbc/metadata.yaml',
    'scripts/e2e.py', 'scripts/e2e_redis.py', 'scripts/enterprise_env.py',
)
# Documents describing the bundled driver. Historical validation records keep the revision they tested.
DRIVER_DOCS = ('README.md', 'connectors/source-redis-adbc/README.md', 'docs/source-consistency.md', 'docs/releasing.md')
INDEX_TYPES = ('application/vnd.oci.image.index.v1+json', 'application/vnd.docker.distribution.manifest.list.v2+json')


def version_tuple(text):
    return tuple(int(part) for part in text.removeprefix('go').removeprefix('v').split('.'))


def fetch(url, headers=None):
    request = urllib.request.Request(url, headers={'User-Agent': 'redis-airbyte-connector-release', **(headers or {})})
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read(), response.headers


def github(path, accept='application/vnd.github+json'):
    headers = {'Accept': accept}
    if token := os.environ.get('GH_TOKEN') or os.environ.get('GITHUB_TOKEN'):
        headers['Authorization'] = 'Bearer ' + token
    return fetch('https://api.github.com/' + path, headers)[0]


def upstream_file(ref, path):
    return github(f'repos/{UPSTREAM}/contents/{path}?ref={ref}', 'application/vnd.github.raw+json').decode()


def go_requirement(go_mod):
    """Return the highest Go release named by the go and toolchain directives."""
    found = re.findall(r'^(?:go|toolchain go)\s*(\d+\.\d+(?:\.\d+)?)\s*$', go_mod, re.MULTILINE)
    if not found:
        raise RuntimeError('Redis ADBC go/go.mod has no go directive')
    return max(('.'.join((version.split('.') + ['0'])[:3]) for version in found), key=version_tuple)


def storage_format(snapshot_source):
    formats = set(re.findall(r"'format',\s*'(\d+)'", snapshot_source))
    if len(formats) != 1:
        raise RuntimeError('Could not determine the Redis ADBC storage format; review storage compatibility manually')
    return formats.pop()


def golang_digest(tag):
    """Resolve the multi-architecture index digest of an official golang image."""
    token = json.loads(fetch('https://auth.docker.io/token?service=registry.docker.io&scope=repository:library/golang:pull')[0])['token']
    body, headers = fetch(f'https://registry-1.docker.io/v2/library/golang/manifests/{tag}',
                          {'Authorization': 'Bearer ' + token, 'Accept': ','.join(INDEX_TYPES)})
    digest = 'sha256:' + hashlib.sha256(body).hexdigest()
    if headers['Docker-Content-Digest'] != digest:
        raise RuntimeError(f'golang:{tag} manifest checksum mismatch')
    architectures = {m['platform']['architecture'] for m in json.loads(body).get('manifests', [])
                     if m.get('platform', {}).get('os') == 'linux'}
    if not {'amd64', 'arm64'} <= architectures:
        raise RuntimeError(f'golang:{tag} does not provide both amd64 and arm64 images')
    return digest


def tag_exists(root, tag):
    return subprocess.run(['git', 'ls-remote', '--exit-code', '--tags', 'origin', f'refs/tags/{tag}'],
                          cwd=root, capture_output=True).returncode == 0


def current(root):
    dockerfile = (root / 'Dockerfile').read_text()
    golang = re.search(r'^FROM golang:([\d.]+)-bookworm@(sha256:[0-9a-f]{64}) AS driver$', dockerfile, re.MULTILINE)
    driver = re.search(r'^ARG REDIS_ADBC_VERSION=(\S+)$', dockerfile, re.MULTILINE)
    ref = re.search(r'^ARG REDIS_ADBC_REF=(\w+)$', dockerfile, re.MULTILINE)
    storage = re.search(r'uses storage protocol (\d+)', (root / 'README.md').read_text())
    if not (golang and driver and ref and storage):
        raise RuntimeError('Dockerfile or README no longer matches the pinned driver layout; update scripts/driver_release.py')
    return {
        'version': tomllib.loads((root / 'pyproject.toml').read_text())['project']['version'],
        'driver_version': driver.group(1), 'driver_ref': ref.group(1),
        'go_version': golang.group(1), 'golang_digest': golang.group(2), 'storage_format': storage.group(1),
    }


def plan(root, driver_version=None):
    """Describe the next release, or return None when the newest stable driver is already pinned."""
    state = current(root)
    tag = driver_version or json.loads(github(f'repos/{UPSTREAM}/releases/latest'))['tag_name']
    if not STABLE_TAG.fullmatch(tag):
        raise RuntimeError(f'Redis ADBC {tag} is not a stable vX.Y.Z release tag')
    if version_tuple(tag) <= version_tuple(state['driver_version']):
        return None
    version = tag.removeprefix('v')
    if tag_exists(root, tag):
        raise RuntimeError(f'Connector tag {tag} already exists, but main still pins Redis ADBC '
                           f'{state["driver_version"]}; release this driver manually under a new version')
    ref = json.loads(github(f'repos/{UPSTREAM}/commits/{tag}'))['sha']
    storage = storage_format(upstream_file(ref, 'go/snapshot.go'))
    if storage != state['storage_format']:
        raise RuntimeError(f'Redis ADBC {tag} uses storage format {storage}, but the connector documents protocol '
                           f'{state["storage_format"]}. Review the migration impact and update the docs and spec first.')
    go_version = go_requirement(upstream_file(ref, 'go/go.mod'))
    if version_tuple(go_version) <= version_tuple(state['go_version']):
        go_version, digest = state['go_version'], state['golang_digest']
    else:
        digest = golang_digest(f'{go_version}-bookworm')
    return {'old': state, 'version': version, 'tag': tag, 'driver_version': tag, 'driver_ref': ref,
            'go_version': go_version, 'golang_digest': digest}


def literal(value):
    return r'(?<![\w.])' + re.escape(value) + r'(?!\w|\.\d)'


def substitute(root, path, pattern, replacement, required=True):
    file = root / path
    text, count = re.subn(pattern, replacement, file.read_text(), flags=re.MULTILINE)
    if required and not count:
        raise RuntimeError(f'{path} no longer matches {pattern!r}; update scripts/driver_release.py')
    file.write_text(text)


def apply(root, release):
    old = release['old']
    for path in VERSION_FILES:
        substitute(root, path, literal(old['version']), release['version'])
    for path in DRIVER_DOCS:
        substitute(root, path, literal(old['driver_version']), release['driver_version'])
        substitute(root, path, literal(old['driver_ref']), release['driver_ref'], required=False)
    substitute(root, 'Dockerfile', r'^ARG REDIS_ADBC_REF=\w+$', f'ARG REDIS_ADBC_REF={release["driver_ref"]}')
    substitute(root, 'Dockerfile', r'^ARG REDIS_ADBC_VERSION=\S+$', f'ARG REDIS_ADBC_VERSION={release["driver_version"]}')
    substitute(root, 'Dockerfile', r'^FROM golang:\S+ AS driver$',
               f'FROM golang:{release["go_version"]}-bookworm@{release["golang_digest"]} AS driver')
    substitute(root, 'scripts/build_native.py', r'^DRIVER_REF = "\w+"$', f'DRIVER_REF = "{release["driver_ref"]}"')
    substitute(root, 'scripts/build_native.py', r'^DRIVER_VERSION = "\S+"$', f'DRIVER_VERSION = "{release["driver_version"]}"')
    substitute(root, 'scripts/build_native.py', r'^GO_VERSION = "[\d.]+"$', f'GO_VERSION = "{release["go_version"]}"')
    substitute(root, 'tests/test_shared_snapshot_integration.py', r'(\["driver_version"\] == )"v[\d.]+"',
               rf'\1"{release["driver_version"]}"')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--driver-version', help='Redis ADBC release tag to pin (default: the latest stable release)')
    parser.add_argument('--dry-run', action='store_true', help='Report the next release without changing files')
    args = parser.parse_args()
    release = plan(ROOT, args.driver_version)
    outputs = {'update': 'false'}
    if release is None:
        print(f'Redis ADBC {current(ROOT)["driver_version"]} is already the pinned latest stable release.')
    else:
        old = release['old']
        print(f'Connector {old["version"]} -> {release["version"]}; Redis ADBC {old["driver_version"]} -> '
              f'{release["driver_version"]} ({release["driver_ref"]}); Go {old["go_version"]} -> {release["go_version"]}')
        if not args.dry_run:
            apply(ROOT, release)
        outputs = {'update': 'true', **{key: release[key] for key in ('version', 'tag', 'driver_version', 'driver_ref', 'go_version')}}
    if path := os.environ.get('GITHUB_OUTPUT'):
        with open(path, 'a') as output:
            output.writelines(f'{key}={value}\n' for key, value in outputs.items())


if __name__ == '__main__':
    main()
