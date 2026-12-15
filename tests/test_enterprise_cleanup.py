import json

import pytest

from scripts import enterprise_env as env


@pytest.mark.parametrize('container,network', [(True, True), (False, True), (False, False)])
def test_cleanup_partial_start_without_state(tmp_path, monkeypatch, container, network):
    monkeypatch.setattr(env, 'DIRECTORY', tmp_path / 'fixture')
    env.DIRECTORY.mkdir()
    calls = []

    def docker(*args):
        calls.append(args)
        if args[:2] == ('ps', '-a'):
            return env.NAME if container else ''
        if args[:2] == ('network', 'ls'):
            return env.NAME if network else ''
        if args[0] == 'inspect':
            return json.dumps([{'Config': {'Labels': {env.LABEL: str(env.ROOT)}}}])
        if args[:2] == ('network', 'inspect'):
            return json.dumps([{'Labels': {env.LABEL: str(env.ROOT)}}])
        return ''

    monkeypatch.setattr(env, 'docker', docker)
    env.down()
    assert not env.DIRECTORY.exists()
    assert (('rm', '-f', env.NAME) in calls) == container
    assert (('network', 'rm', env.NAME) in calls) == network


def test_cleanup_refuses_unowned_network_before_removing_container(tmp_path, monkeypatch):
    monkeypatch.setattr(env, 'DIRECTORY', tmp_path)
    calls = []

    def docker(*args):
        calls.append(args)
        if args[0] == 'ps' or args[:2] == ('network', 'ls'):
            return env.NAME
        if args[0] == 'inspect':
            return json.dumps([{'Config': {'Labels': {env.LABEL: str(env.ROOT)}}}])
        return json.dumps([{'Labels': {}}])

    monkeypatch.setattr(env, 'docker', docker)
    with pytest.raises(RuntimeError, match='network not owned'):
        env.down()
    assert not any(args[0] == 'rm' for args in calls)
    assert tmp_path.exists()


def test_start_records_cleanup_state_before_allocating_resources(tmp_path, monkeypatch):
    monkeypatch.setattr(env, 'ROOT', tmp_path)
    monkeypatch.setattr(env, 'DIRECTORY', tmp_path / 'secrets' / 'enterprise-test')

    def docker(*args):
        state = json.loads((env.DIRECTORY / 'state.json').read_text())
        assert state['container'] == env.NAME and state['network'] == env.NAME
        raise RuntimeError('allocation failed')

    monkeypatch.setattr(env, 'docker', docker)
    with pytest.raises(RuntimeError, match='allocation failed'):
        env.up()
