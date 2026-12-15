import logging
import subprocess

from fmdata import recipe_fetcher as rf


def test_agent_output_is_truthful(tmp_path, monkeypatch):
    monkeypatch.setattr(rf, 'STORE_DIR', tmp_path)
    script = tmp_path / 'test-fmdata.py'
    monkeypatch.setattr(rf, 'AGENT_SCRIPT_ALLOWLIST', {'test': str(script)})
    output = tmp_path / 'output.csv'
    recipe = {'file': 'output.csv'}
    cfg = {'command': f'python3 {script}'}
    missing = rf.RecipeFetcher()._fetch_agent('x', recipe, cfg)
    assert missing['status'] == 'error' and missing.get('http_status') == 410
    script.write_text('# stub\n')
    def run(*args, **kwargs):
        return subprocess.CompletedProcess(args[0], 0, '', '')
    monkeypatch.setattr(rf.subprocess, 'run', run)
    fetcher = rf.RecipeFetcher()
    assert fetcher._fetch_agent('x', recipe, cfg)['status'] == 'error'
    output.write_text('x\n1\n')
    assert fetcher._fetch_agent('x', recipe, cfg)['status'] == 'unchanged'
    def write(*args, **kwargs):
        output.write_text('x\n1\n2\n')
        return subprocess.CompletedProcess(args[0], 0, '', '')
    monkeypatch.setattr(rf.subprocess, 'run', write)
    result = fetcher._fetch_agent('x', recipe, cfg)
    assert result['status'] == 'ok' and result['rows'] == 2


def test_remote_env_is_not_logged(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(rf, 'STORE_DIR', tmp_path)
    monkeypatch.setattr(rf, 'REMOTE_HOST_ALLOWLIST', ['host'])
    monkeypatch.setenv('AUDIT_SECRET', 'hidden-sensitive-value')
    monkeypatch.setattr(rf.subprocess, 'run', lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, 'x\n1\n', ''))
    with caplog.at_level(logging.INFO, logger='fmdata.recipe_fetcher'):
        result = rf.RecipeFetcher()._fetch_remote('x', {'file': 'x.csv'}, {'host': 'host', 'command': 'get-data', 'env': ['AUDIT_SECRET']})
    assert result['status'] == 'ok'
    assert 'hidden-sensitive-value' not in caplog.text
