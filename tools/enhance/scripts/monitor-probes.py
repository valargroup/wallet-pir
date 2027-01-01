#!/usr/bin/env python3
"""Pull the last successful deployment's attested probes on the independent monitor."""
import argparse
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import tarfile
import tempfile

REPO = 'valargroup/wallet-pir'
CONFIG = Path('/etc/pir-monitor/service-probes.json')
STATE = Path('/var/lib/pir-monitor/probes')
ACTIVE = STATE / 'active.json'
SERVICES = ('status', 'transparent')
RETARGET = runpy.run_path(str(Path(__file__).with_name('retarget-transparent-quality.py')))


def gh(*args):
    env = dict(os.environ, GH_TOKEN=credential('github-read').read_text().strip(),
               GH_PROMPT_DISABLED='1')
    return subprocess.check_output(['gh', *args], env=env, text=True, timeout=120)


def credential(name):
    return Path(os.environ['CREDENTIALS_DIRECTORY']) / name


def target():
    # Only the protected Deploy workflow can nominate a revision. A PR artifact
    # with the same name cannot select an executable.
    artifacts = json.loads(gh('api', f'repos/{REPO}/actions/artifacts?name=monitor-target'))['artifacts']
    for artifact in sorted(artifacts, key=lambda a: a['id'], reverse=True):
        source = artifact['workflow_run']
        if artifact['expired'] or source['head_branch'] != 'main':
            continue
        run = json.loads(gh('api', f"repos/{REPO}/actions/runs/{source['id']}"))
        if (run['path'] == '.github/workflows/deploy.yml' and run['event'] == 'workflow_dispatch'
                and run['head_branch'] == 'main' and run['conclusion'] == 'success'
                and run['head_repository']['full_name'] == REPO):
            return artifact['id'], str(source['id'])
    return None


def download(run, folder):
    gh('run', 'download', run, '-R', REPO, '-n', 'monitor-target', '-D', str(folder))
    sha = (folder / 'revision').read_text().strip()
    if not re.fullmatch('[0-9a-f]{40}', sha):
        raise ValueError('invalid deployed commit')
    bundle = folder / 'pir-probe.tar.gz'
    gh('release', 'download', 'build-' + sha[:12], '-R', REPO,
       '-p', bundle.name, '-D', str(folder))
    gh('attestation', 'verify', str(bundle), '--repo', REPO,
       '--source-ref', 'refs/heads/main', '--source-digest', sha,
       '--signer-workflow', REPO + '/.github/workflows/release.yml', '--deny-self-hosted-runners')
    with tarfile.open(bundle, 'r:gz') as archive:
        for name in ('pir-publisher', 'quality-canary', 'fixtures/transparent-history.json',
                     'fixtures/transparent-history.pins.json'):
            member = archive.getmember('./' + name)
            if not member.isfile():
                raise ValueError(f'{name} must be a regular file')
            path = folder / Path(name).name
            with path.open('xb') as output:
                shutil.copyfileobj(archive.extractfile(member), output)
            path.chmod(0o400 if name.startswith('fixtures/') else 0o500)
    bundle.unlink()
    return sha


def candidate(folder):
    fixture = folder / 'transparent-history.json'
    pins = RETARGET['load'](folder / 'transparent-history.pins.json')
    if pins['fixture_sha256'] != RETARGET['sha256'](fixture):
        raise ValueError('fixture digest mismatch')
    _, history = RETARGET['monitor_changes'](CONFIG, folder / 'quality-canary', fixture, pins)
    status, = [list(c['command']) for c in RETARGET['load'](CONFIG) if c['service'] == 'status']
    if status[1:3] != ['status', 'probe-live'] or '--skip-chain-check' in history:
        raise ValueError('both probes must use the monitor node')
    status[0] = str(folder / 'pir-publisher')
    return {'status': status, 'transparent': history}


def smoke(commands):
    for service, args in commands.items():
        command = args.copy()
        command[command.index('--cookie') + 1] = str(credential('chain-rpc-cookie'))
        if service == 'transparent' and '--all' not in command:
            command.append('--all')
        result = subprocess.run(command, capture_output=True, timeout=120, check=True)
        reply = json.loads(result.stdout.splitlines()[-1])
        if service == 'status':
            passed = (reply.get('phase') == 'live_encrypted_probe'
                      and reply['correct'] == reply['queries'] > 0)
        else:
            passed = reply.get('passed') is True
        if not passed:
            raise RuntimeError(f'{service} preflight failed')


def update():
    STATE.mkdir(mode=0o700, parents=True, exist_ok=True)
    current = RETARGET['load'](ACTIVE) if ACTIVE.exists() else {}
    selected = target()
    if not selected or selected[0] <= current.get('receipt', 0):
        return
    receipt, run = selected
    with tempfile.TemporaryDirectory(dir=STATE) as tmp:
        folder = Path(tmp)
        sha = download(run, folder)
        release = STATE / str(receipt)
        if release.exists():
            # Retry a staged update interrupted before the atomic switch.
            shutil.rmtree(release)
        folder.rename(release)
        commands = candidate(release)
        smoke(commands)
        if target() != selected:
            raise RuntimeError('deployment changed during preflight')
        staged = STATE / 'next.json'
        staged.write_text(json.dumps(dict(receipt=receipt, sha=sha, commands=commands)))
        staged.replace(ACTIVE)
        print(f'Activated Status and History probes from {sha}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['update', 'config', *SERVICES])
    action = parser.parse_args().action
    if action == 'update':
        update()
        return
    if action == 'config':
        entries = RETARGET['load'](CONFIG)
        for entry in entries:
            if entry['service'] in SERVICES:
                entry['command'] = [str(Path(__file__).resolve()), entry['service']]
        print(json.dumps(entries, indent=2))
        return
    if ACTIVE.exists():
        args = RETARGET['load'](ACTIVE)['commands'][action]
    else:
        args, = [c['command'] for c in RETARGET['load'](CONFIG) if c['service'] == action]
    os.execv(args[0], args)


if __name__ == '__main__':
    main()
