import json
from pathlib import Path
import re
import shutil
import tomllib

import pytest

from scripts import driver_release

ROOT = Path(__file__).resolve().parents[1]
NEW_REF = 'a' * 40
NEW_DIGEST = 'sha256:' + 'b' * 64
SNAPSHOT = "redis.call('HSET', k, 'format', '17', 'root', id)\nif redis.call('HGET', k, 'format') ~= '17' then"


@pytest.fixture
def checkout(tmp_path):
    for path in {*driver_release.VERSION_FILES, *driver_release.DRIVER_DOCS,
                 'scripts/build_native.py', 'tests/test_shared_snapshot_integration.py'}:
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / path, tmp_path / path)
    return tmp_path


@pytest.fixture
def upstream(monkeypatch, checkout):
    state = driver_release.current(checkout)
    remote = {'tag': 'v9.8.7', 'go.mod': f'go {state["go_version"]}\n', 'snapshot': SNAPSHOT, 'exists': False}
    monkeypatch.setattr(driver_release, 'github', lambda path: json.dumps(
        {'tag_name': remote['tag']} if path.endswith('/releases/latest') else {'sha': NEW_REF}).encode())
    monkeypatch.setattr(driver_release, 'upstream_file',
                        lambda ref, path: remote['go.mod' if path == 'go/go.mod' else 'snapshot'])
    monkeypatch.setattr(driver_release, 'tag_exists', lambda root, tag: remote['exists'])
    monkeypatch.setattr(driver_release, 'golang_digest', lambda tag: NEW_DIGEST)
    return remote


def test_pinned_latest_release_needs_no_update(checkout, upstream):
    upstream['tag'] = driver_release.current(checkout)['driver_version']
    assert driver_release.plan(checkout) is None


def test_bump_pins_driver_and_matching_connector_version(checkout, upstream):
    old = driver_release.current(checkout)
    driver_release.apply(checkout, driver_release.plan(checkout))
    dockerfile = (checkout / 'Dockerfile').read_text()
    assert tomllib.loads((checkout / 'pyproject.toml').read_text())['project']['version'] == '9.8.7'
    assert f'ARG REDIS_ADBC_REF={NEW_REF}\nARG REDIS_ADBC_VERSION=v9.8.7\n' in dockerfile
    assert dockerfile.count('io.airbyte.version=9.8.7') == 2
    assert f'FROM golang:{old["go_version"]}-bookworm@{old["golang_digest"]} AS driver' in dockerfile
    native = (checkout / 'scripts/build_native.py').read_text()
    assert f'DRIVER_REF = "{NEW_REF}"' in native and 'DRIVER_VERSION = "v9.8.7"' in native
    assert '["driver_version"] == "v9.8.7"' in (checkout / 'tests/test_shared_snapshot_integration.py').read_text()
    for kind in ('source', 'destination'):
        assert 'dockerImageTag: 9.8.7\n' in (checkout / f'connectors/{kind}-redis-adbc/metadata.yaml').read_text()
    for path in driver_release.VERSION_FILES:
        assert not re.search(driver_release.literal(old['version']), (checkout / path).read_text()), path
    for path in driver_release.DRIVER_DOCS:
        text = (checkout / path).read_text()
        assert 'v9.8.7' in text and not re.search(driver_release.literal(old['driver_version']), text), path
        assert old['driver_ref'] not in text, path


def test_newer_go_requirement_repins_the_golang_image(checkout, upstream):
    upstream['go.mod'] = 'go 1.27.4\n\ntoolchain go1.99.1\n'
    driver_release.apply(checkout, driver_release.plan(checkout))
    assert f'FROM golang:1.99.1-bookworm@{NEW_DIGEST} AS driver' in (checkout / 'Dockerfile').read_text()
    assert 'GO_VERSION = "1.99.1"' in (checkout / 'scripts/build_native.py').read_text()


def test_go_language_version_is_a_full_release():
    assert driver_release.go_requirement('module x\n\ngo 1.28\n') == '1.28.0'


def test_storage_format_change_blocks_the_release(checkout, upstream):
    upstream['snapshot'] = SNAPSHOT.replace("'17'", "'18'")
    with pytest.raises(RuntimeError, match='storage format 18'):
        driver_release.plan(checkout)


def test_existing_connector_tag_blocks_the_release(checkout, upstream):
    upstream['exists'] = True
    with pytest.raises(RuntimeError, match='already exists'):
        driver_release.plan(checkout)


def test_prerelease_driver_tag_is_rejected(checkout, upstream):
    with pytest.raises(RuntimeError, match='not a stable'):
        driver_release.plan(checkout, 'v9.9.9-rc1')
