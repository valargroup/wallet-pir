"""First activation after pir-deploy has prepared and switched the two binaries.

Each step compares a fresh rendering to the approved plan. Keep the previous
files on their own host, under a private directory named by the plan hash.
Only hashes and paths are returned to the operator.
"""
from hashlib import sha256
import json
from pathlib import Path
import re
from uuid import uuid4

from . import coordinator_edge, descriptors
from . import recovery_witness as recovery
from .engine import DeployError, mutation_fence
from .remote import SSHExecutor, production_lock

GUARD = 'systemd/system/pir-publisher.service.d/v13-guard.conf'
COMPAT = 'pir-v12-compat-publisher.service'
ORDER = f'systemd/system/{COMPAT}.d/publisher-order.conf'
CURRENT = '/opt/wallet-pir/publisher/current/pir-publisher'
RELEASES = '/opt/wallet-pir/pir-publisher/releases'
EDGE = 'caddy/Caddyfile'
CONTROL = 'wallet-pir/pirctl.conf'
PUBLISHER = 'wallet-pir/publisher.json'
QUERY = 'wallet-pir-query/query-server.json'
HOSTS = {'coord': 'enhance-pir-coordinator-01', 'query02': 'wallet-pir-query-02'}


def require(ok, reason):
    if not ok:
        raise DeployError(reason)


def digest(text):
    return None if text is None else sha256(text.encode()).hexdigest()


def startup_files(read, sha):
    """Keep the old release available for rollback and leave both revision checks intact."""
    guard = read(GUARD)
    prefix = f'ExecStartPre=/usr/bin/test {CURRENT} -ef {RELEASES}/'
    lines = [line for line in (guard or '').splitlines() if line.startswith('ExecStartPre=')]
    require(len(lines) == 1 and lines[0].startswith(prefix) and read(ORDER) is None,
            'expected a single installed release pin and no compatibility ordering')
    old = lines[0][len(prefix):]
    require(re.fullmatch('[a-f0-9]{12}/pir-publisher', old), 'invalid original release pin')
    require(re.fullmatch('[a-f0-9]{40}', sha) and not old.startswith(sha[:12]), 'expected a distinct release')
    test = f'test {CURRENT} -ef {RELEASES}/'
    rule = f"ExecStartPre=/bin/sh -ec '{test}{old} || {test}{sha[:12]}/pir-publisher'"
    # After reverses on shutdown. A shared restart first releases the old writer's
    # lock, runs the existing carry checks, then starts the compatibility writer.
    return {GUARD: guard.replace(lines[0], rule) + f'\n[Unit]\nWants={COMPAT}\n',
            ORDER: '[Unit]\nPartOf=pir-publisher.service\nAfter=pir-publisher.service\n'}


def files(phase, read):
    """Keep both wallet sites unchanged while publisher and replica catch up."""
    if phase == 'publisher':
        changes = recovery.render('coord', read)
        changes[EDGE] = changes.pop(EDGE + '.provider')
        return changes
    if phase == 'query':
        changes = recovery.render('query02', read)
        del changes[EDGE]
        return changes
    edge = read(EDGE)
    if phase == 'query-edge':
        require(json.loads(read(QUERY)).get(recovery.PRODUCT, {}).get('enabled'), 'replica not enabled')
        return {EDGE: recovery.query_edge(edge)}
    require(phase == 'wallet-edge' and '/provider/recovery-witness/v1/*' in edge, 'provider missing')
    span = coordinator_edge.site_span(edge, coordinator_edge.UNIFIED_HOST)
    return {EDGE: coordinator_edge.replace_in_site(edge, span, recovery.wallet_site)}


def fingerprint(phase, sha, before, after):
    plan = {'phase': phase, 'sha': sha, 'files': {
        name: [digest(before[name]), digest(text)] for name, text in after.items()}}
    return digest(json.dumps(plan, sort_keys=True))


class Activation:
    def __init__(self, executor, phase, sha):
        require(re.fullmatch('[a-f0-9]{40}', sha), 'a full release commit is required')
        self.ex, self.phase, self.sha = executor, phase, sha
        self.host = 'query02' if phase.startswith('query') else 'coord'
        self.unit, self.component, self.config, self.state, self.asset = (
            ('wallet-pir-query', 'query', QUERY, recovery.QUERY_STATE, 'pir-query-server')
            if self.host == 'query02' else
            ('pir-publisher', 'publisher', PUBLISHER, recovery.PUBLISHER_STATE, 'pir-publisher'))
        self.release = f'/opt/wallet-pir/{self.asset}/releases/{sha[:12]}'
        self.service = phase in ('query', 'publisher')

    def run(self, *command, timeout=45, host=None):
        code, output = self.ex.run(host or self.host, command, timeout)
        require(code == 0, f'{host or self.host}: {command[0]} {command[1:2]} exited {code}')
        return output.strip()

    def identify(self, host):
        require(self.run('hostname', host=host) == HOSTS[host], 'unexpected deployment host')

    def read(self, name):
        return self.ex.read(self.host, '/etc/' + name)

    def restore_pinned(self, lock=None):
        guard = self.read(GUARD)
        current = CURRENT
        binary = self.release + '/pir-publisher'
        require(guard and f'ExecStartPre=/usr/bin/test {current} -ef {binary}' in guard.splitlines(),
                'wrong pinned build')
        require(self.run('readlink', '-f', current) == binary, 'rollback link is not pinned')
        require(self.run('systemctl', 'show', self.unit, '-p', 'SubState', '--value') == 'auto-restart',
                'publisher no longer awaiting restart')
        compat = COMPAT
        self.run('systemctl', 'is-active', compat)
        if lock is None:
            return
        lock.verify()
        try:
            self.ex.systemctl(self.host, 'stop', compat)
            lock.verify()
            self.ex.systemctl(self.host, 'start', 'pir-publisher.service')
        finally:
            self.ex.systemctl(self.host, 'start', compat)
        self.run('systemctl', 'is-active', compat)
        self.run('pirctl', 'verify', 'publisher', timeout=160)

    def plan(self):
        captured = {}

        def read(name):
            if name not in captured:
                captured[name] = self.read(name)
            return captured[name]

        after = startup_files(read, self.sha) if self.phase == 'startup' else files(self.phase, read)
        before = {name: read(name) for name in after}
        return before, after, fingerprint(self.phase, self.sha, before, after)

    def validate(self, after, current):
        require((self.ex.read(self.host, self.release + '/revision') or '').strip() == self.sha,
                'prepared build revision differs')
        if self.phase == 'startup':
            self.run('systemctl', 'is-active', COMPAT)
            self.run('systemctl', 'is-active', 'pir-publisher.service')
            pinned = self.read(GUARD).split(' -ef ')[-1].strip().splitlines()[0]
            self.run('/usr/bin/test', CURRENT, '-ef', pinned)
            self.run(self.release + '/pir-publisher', '--config', '/etc/' + PUBLISHER,
                     '--check', '--check-journals', timeout=180)
            return
        if current:
            pid = self.run('systemctl', 'show', self.unit, '-p', 'MainPID', '--value')
            require(pid.isdigit() and self.run('readlink', f'/proc/{pid}/exe') == self.release + '/' + self.asset,
                    'deploy the binary with pir-deploy before activation')
        if self.phase == 'query' and current:
            status, body = self.ex.http_get('query02', 'https://' + recovery.PROVIDER +
                                            '/provider/recovery-witness/v1/current', timeout=10)
            require(status == 200 and json.loads(body).get('eligible') is True
                    and json.loads(body).get('publication'), 'no eligible recovery publication')
        if self.phase == 'publisher':
            self.run('python3', '-c', 'import socket; socket.socket().bind(("127.0.0.1",18381))')
        if not self.service:
            control = self.ex.read('query02', '/etc/' + CONTROL)
            require(any(row.startswith('query ') and recovery.PRODUCT in row.split('products=')[-1].split(',')
                        for row in control.splitlines()), 'missing encrypted recovery check')
            self.run('pirctl', 'verify', 'query', host='query02', timeout=160)
            if self.phase == 'wallet-edge':
                self.run('pirctl', 'public', 'https://' + recovery.QUERY, recovery.PRODUCT, self.sha, timeout=90)
        for name in (self.config, EDGE):
            if name not in after:
                continue
            tmp = '/run/wallet-pir-candidate-' + uuid4().hex
            self.ex.write(self.host, tmp, after[name].encode(), 0o600)
            try:
                if name == EDGE:
                    self.run('caddy', 'validate', '--adapter', 'caddyfile', '--config', tmp)
                else:
                    self.run(self.release + '/' + self.asset, '--config', tmp, '--check', timeout=120)
            finally:
                self.ex.remove(self.host, tmp)

    def install(self, before, after, lock):
        for name, data in after.items():
            lock.verify()
            require(self.read(name) == before[name], 'input changed: ' + name)
            path = '/etc/' + name
            if data is None:
                self.ex.remove(self.host, path)
            else:
                if before[name] is None:
                    self.ex.mkdir(self.host, str(Path(path).parent), 0o755)
                self.ex.write(self.host, path, data.encode(), 0o600 if name == PUBLISHER else 0o644)
        if self.phase == 'startup':
            lock.verify()
            self.run('systemd-analyze', 'verify', '--man=no', '--recursive-errors=no',
                     'pir-publisher.service', COMPAT)
            self.ex.systemctl(self.host, 'daemon-reload')
            if after[ORDER] is not None:
                for prop in ('After', 'PartOf'):
                    units = self.run('systemctl', 'show', COMPAT, '-p', prop, '--value')
                    require('pir-publisher.service' in units.split(), 'missing publisher ' + prop)
                self.run('systemctl', 'is-active', COMPAT)
            return
        if self.service:
            lock.verify()
            self.ex.systemctl(self.host, 'daemon-reload')
            lock.verify()
            self.ex.systemctl(self.host, 'restart', self.unit + '.service')
        if EDGE in after:
            lock.verify()
            self.ex.systemctl(self.host, 'reload', 'caddy.service')
        if self.service:
            self.run('pirctl', 'verify', self.component, '--cold', timeout=3630)

    def record_stage(self, lock, generation):
        """Keep the expected state on the coordinator even if verification fails."""
        if self.phase == 'startup':
            return
        directory = '/var/lib/pir-apm/recovery'
        lock.verify()
        self.ex.mkdir('coord', directory, 0o755)
        self.ex.write('coord', f'{directory}/{self.phase}', generation.encode(), 0o644)

    def apply(self, lock, expected, rollback):
        require(re.fullmatch('[a-f0-9]{64}', expected), 'invalid plan digest')
        backup = '/var/lib/wallet-pir-recovery/' + expected + '.json'
        if rollback:
            saved = self.ex.read(self.host, backup)
            require(saved, 'missing private backup')
            before, after = json.loads(saved)
            require(fingerprint(self.phase, self.sha, before, after) == expected, 'backup differs')
            live = {name: self.read(name) for name in after}
            require(all(value in (before[name], after[name]) for name, value in live.items()),
                    'live configuration changed after installation')
            self.install(live, before, lock)
            self.record_stage(lock, 'off')
            return
        before, after, actual = self.plan()
        require(actual == expected, 'plan changed, run preflight again')
        self.validate(after, current=True)
        lock.verify()
        self.ex.mkdir(self.host, str(Path(backup).parent), 0o700)
        self.ex.write(self.host, backup, json.dumps([before, after]).encode(), 0o600)
        if self.service:
            self.ex.mkdir(self.host, self.state, 0o700)
            require(self.run('realpath', self.state) == self.state, 'unexpected state symlink')
        self.record_stage(lock, uuid4().hex)
        self.install(before, after, lock)
        if self.phase.endswith('-edge'):
            origin = recovery.QUERY if self.phase == 'query-edge' else coordinator_edge.UNIFIED_HOST
            self.run('pirctl', 'public', 'https://' + origin, recovery.PRODUCT, self.sha,
                     host='coord', timeout=120)


def dispatch(args, executor):
    inventory = descriptors.load_inventory(args.inventory)
    require(inventory.lock == {'type': 'remote', 'host': 'coord'} and HOSTS.keys() <= inventory.hosts.keys(),
            'expected coord lock and query02 host')
    ex = executor or SSHExecutor(inventory)
    step = Activation(ex, args.phase, args.sha)
    for host in HOSTS:
        step.identify(host)
    if args.command == 'recovery-restore-preflight':
        mutation_fence(inventory, ex)
        step.restore_pinned()
        return {'pinned': step.sha}
    if args.command in ('recovery-plan', 'recovery-preflight'):
        mutation_fence(inventory, ex)
        before, after, checksum = step.plan()
        if args.command == 'recovery-preflight':
            step.validate(after, current=False)
        return {'host': step.host, 'files': sorted(before), 'plan_sha256': checksum}
    owner = 'recovery-' + uuid4().hex
    with production_lock(inventory, ex) as lock:
        mutation_fence(inventory, ex, lock)
        step.run('pirctl', 'lease', 'take', owner, '4800', host='coord')
        try:
            if args.command == 'recovery-restore-deploy':
                step.restore_pinned(lock)
            else:
                step.apply(lock, args.expect_plan_sha256, args.command == 'recovery-rollback')
        finally:
            step.run('pirctl', 'lease', 'drop', owner, host='coord')
    return {'host': step.host, 'operation': args.command, 'phase': step.phase}
