"""Compile the selected CPU fast tests, then run their reported binaries.

Cargo unifies features for every package named in one command. Shared crates,
product libraries, and the publisher and query hosts stay on one command with
a fixed feature set, so a warm cache still hits. Transparent publication tests
live in those libraries. Enabling history and detail on the publisher binary
links that library again and is not part of this command. The query host's own
Transparent `ci_smoke` names `pir-query-server/transparent-history`. Detail is
pinned beside it on the same command. The host's dev-dependency does not force
those roles on, so the second command can leave them off. Moving the hosts onto
another command changes that unification and rebuilds the closure. The
in-process Enhance hint target stays on that second command with the query
host's Enhance and Status roles only. That command links those two harnesses
and pins the shared features the other roots contribute, instead of relinking
every root under the swapped host features. Transparent history and detail
stay on the first command, so one rustc does not build both stacks. That second
command stays off the stable target directory, so it cannot replace the
query-server executable operator tests from the first command run. Recovery-witness
packages stay off that stable command: they enable the chain reader's recovery
adapter and would rebuild the shared graph. The recovery follow target and
publisher fixtures compile in one side target directory, and the hint command
compiles in its own target directory, so those feature sets cannot rebuild the
warm closure. A shared diff that selects one recovery package still compiles
that same recovery command. Those side compiles overlap the stable commands
and each other: the Cargo writers use different target directories, recovery
keeps two build jobs and the fixture and hint commands keep four, so
the writers stay inside the fast runner's memory cap. Fixtures compile
before recovery on that side target, so the fixtures feature set stays warm.
A lockfile change rebuilds the stable graph first, then compiles recovery,
fixtures and the hint command in that warm directory. Their executables
move to the side target and the stable artifacts are restored, so those
commands reuse the rebuilt third-party crates.
Receiver, status, and
RocksDB chain-node targets stay in qualification.
The Enhance and Transparent reader targets stay on this command: dropping
`testing-node` rebuilds every consumer. Campaign targets are never
selected. Test programs retain their package directory and Cargo environment.
The Enhance and Receiver runtime libraries run alone below eight cores,
counting any cgroup CPU quota. Status cases that prepare a generation stay in
one process so they share that material instead of copying a multi-gigabyte
fixture across lanes. Authority and polling cases do not build it, so they
run as a light program. Below eight cores both status processes run before
the pool. The 8-core fast runner keeps the prepared process as one heavy
pool program and overlaps the light process with Enhance, which peaks lower
than the query host's other partition. The remaining programs share a pool
of at most three processes.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib

from stage import ROOT, run, inherited_fds


def cgroup_cpus(root=Path('/sys/fs/cgroup'), membership=Path('/proc/self/cgroup')):
    """The tightest cgroup v2 CPU quota above this process, or None."""
    try:
        path = next(line[3:] for line in membership.read_text().splitlines()
                    if line.startswith('0::'))
    except (OSError, StopIteration):
        return None
    limits = []
    directory = root / path.lstrip('/')
    while True:
        try:
            quota, period = (directory / 'cpu.max').read_text().split()
            if quota != 'max':
                limits.append(max(1, -(-int(quota) // int(period))))
        except (OSError, ValueError):
            pass
        if directory == root or root not in directory.parents:
            break
        directory = directory.parent
    return min(limits) if limits else None


def cgroup_memory(root=Path('/sys/fs/cgroup'), membership=Path('/proc/self/cgroup')):
    """The tightest cgroup v2 memory limit above this process in bytes, or None."""
    try:
        path = next(line[3:] for line in membership.read_text().splitlines()
                    if line.startswith('0::'))
    except (OSError, StopIteration):
        return None
    limits = []
    directory = root / path.lstrip('/')
    while True:
        try:
            value = (directory / 'memory.max').read_text().strip()
            if value != 'max':
                limits.append(int(value))
        except (OSError, ValueError):
            pass
        if directory == root or root not in directory.parents:
            break
        directory = directory.parent
    return min(limits) if limits else None


# A memory-heavy test program's peak, and what the runner and light programs
# beside it need. Measured peaks on the fast runner were 2.1 to 3.5 GB.
HEAVY_PROGRAM_BYTES = 3 << 30
HEAVY_HEADROOM_BYTES = 2 << 30


def heavy_slots(jobs, limit=None):
    """How many memory-heavy programs may overlap under the runner's memory limit.

    The fast runner's 6 GiB limit fits one. Exceeding it kills the whole runner
    service, which GitHub reports only as lost communication with the runner.
    """
    limit = cgroup_memory() if limit is None else limit
    if limit is None:
        return jobs
    return max(1, min(jobs, (limit - HEAVY_HEADROOM_BYTES) // HEAVY_PROGRAM_BYTES))


def available_cpus():
    """CPUs this process may use: its affinity, bounded by any cgroup quota."""
    if hasattr(os, 'sched_getaffinity'):
        cpus = len(os.sched_getaffinity(0))
    else:
        cpus = os.cpu_count() or 1
    quota = cgroup_cpus()
    return min(cpus, quota) if quota else cpus


def publisher_runs_alone(name, kinds):
    """Archive builds take every core of a 4-core hosted runner.

    The 8-core fast runner still has cores left when the publisher keeps four
    build threads, so it stays in the shared pool there.
    """
    return name == 'transparent-publisher' and 'lib' in kinds and available_cpus() < 8


def status_runs_alone(name, kinds, names):
    """One shared Status fixture keeps its own process.

    Splitting the cases would copy the prepared database. Below eight cores
    that process also runs alone: the 8-core fast runner schedules it as one
    of the three pool programs so the rest of the suite is not stuck behind it.
    """
    return (name == 'pir-query-server' and 'lib' in kinds
            and any(case.startswith('status::') for case in names)
            and available_cpus() < 8)


def isolate_status_fixture(parts, package, kinds, discovered):
    """Mark Status partitions exclusive without marking the host's other roles."""
    for part in parts:
        args = part['args']
        cases = args[args.index('--exact') + 1:] if '--exact' in args else None
        selected = list(discovered) if cases is None else cases
        status_only = cases is None or all(case.startswith('status::') for case in cases)
        if status_only and status_runs_alone(package, kinds, selected):
            part['exclusive'] = True
    return parts


# Unit cases that build full runtimes on every core, each near the case budget.
RUNTIME_LIBRARIES = frozenset({'enhance-shared', 'receiver-indexer'})
# Unit libraries seen holding gigabytes together when the fast runner's 6 GiB
# limit was hit: the query host's product fixtures (2.6 and 3.4 GB in its two
# partitions) and Enhance's prepared runtimes (2.1 to 2.5 GB). Marking more
# libraries serializes them too and pushes the job past its time target.
HEAVY_LIBRARIES = frozenset({'pir-query-server', 'enhance-shared'})


def memory_heavy(name, kinds):
    return name in HEAVY_LIBRARIES and 'lib' in kinds


def pool_flags(name, kinds, identity):
    """Whether a program runs before the pool, and whether it leads the pool.

    The hint oracle and the Enhance publication library run before the pool
    below eight CPUs, where they would miss the case deadline beside the
    runtime matrix. On the 8-core runner they lead the light slots instead.
    Running them first left the serialized heavy chain idle for their whole
    duration. They still start beside the query host and finish before
    Enhance runtime fixtures.
    """
    hint = identity == ('pir-e2e-tests', 'ci_hint')
    enhance_publication = name == 'enhance-publisher' and 'lib' in kinds
    before = (publisher_runs_alone(name, kinds) or runtime_runs_alone(name, kinds)
              or hint or enhance_publication)
    lead = available_cpus() >= 8 and (hint or enhance_publication)
    return before and not lead, lead


# These light libraries finish the shared pool after the heavy chain.
# Starting them beside that chain keeps their wall time off the tail.
LONG_LIGHT_PACKAGES = frozenset({
    'receiver-indexer',
    'transparent-shared',
    'receiver-pir-server',
    'recovery-witness-shared',
})


def program_order(program):
    """Sort key for the shared pool.

    Lead programs take the light slots beside the first heavy program.
    The transparent publisher still precedes other HTTP programs and units.
    Long light libraries start before shorter unit programs so they overlap
    the heavy chain instead of finishing the pool.
    """
    if program.get('lead'):
        return (0, 0, -program.get('case_count', 0))
    publisher = (program.get('package') == 'transparent-publisher'
                 and not program.get('integration') and program.get('case_count', 0) > 0)
    group = 1 if publisher else 2 if program.get('integration') else 3
    late = 0 if program.get('package') in LONG_LIGHT_PACKAGES else 1
    return (group, late, -program.get('case_count', 0))


def runtime_runs_alone(name, kinds):
    """Runtime-building unit libraries keep their cores below eight CPUs.

    With a three-CPU quota, overlapping these programs with each other and with
    the Transparent lanes pushed single cases past the unchanged case budget.
    """
    return name in RUNTIME_LIBRARIES and 'lib' in kinds and available_cpus() < 8


# Dev-dependencies activate only for roots named in one Cargo command. These
# packages define the fast closure. Their feature set does not follow the diff.
# Receiver and Status libraries stay named here: adding them only on a diff
# that touches them changes feature unification and rebuilds wallet-libraries
# crates, which leaves the fast job on the plain three-minute budget.
# The chain reader, its RPC transport, and the pipeline stay named for the same
# reason. Their fast reader targets require `testing-node`. Naming those
# packages only on a diff that touches them, then dropping them on the next
# diff, rebuilds every consumer of the cached graph. Receiver, status, and
# RocksDB reader targets are not fast targets and stay out of this set.
# Only affected packages are executed.
FAST_FEATURE_ROOTS = frozenset({
    'enhance-pir-client',
    'enhance-pir-load-test',
    'enhance-shared',
    'enhance-publisher',
    'pir-e2e-tests',
    'pir-monitor',
    'pir-node-rpc',
    'pir-pipeline',
    'pir-publisher',
    'pir-query-server',
    'receiver-indexer',
    'receiver-pir-server',
    'status-publisher',
    'transparent-publisher',
    'transparent-shared',
    'transparent-tools',
    'zakura-server-chain',
})


def compile_roots(selected, available):
    """Affected packages plus the stable fast dev-dependency closure."""
    selected = set(selected)
    available = set(available)
    missing = selected - available
    if missing:
        raise ValueError('selected fast packages are missing from Cargo metadata: '
                         + ', '.join(sorted(missing)))
    return selected | (FAST_FEATURE_ROOTS & available)


# These three hosts were the slow tail: one feature list compiled Enhance,
# Status, and Transparent into each of them, including the wallet client and
# the chain reader's test node.
HOST_PACKAGES = frozenset({'pir-publisher', 'pir-query-server', 'pir-e2e-tests'})

# Fixture features pull one product's wallet client and chain test node into
# every crate on their command. Fast leaves the chain node in qualification.
# History and detail stay on the stable command. Enhance and Status stay on
# the hint command. One rustc of both stacks does not fit in the fast runner.
TRANSPARENT_QUERY_ROLES = ('pir-query-server/transparent-detail',
                           'pir-query-server/transparent-history')
HINT_HOST_ROLES = ('pir-query-server/enhance', 'pir-query-server/status')
# The hint command does not relink the other stable roots. These are the
# dev-dependency and normal-dependency features those roots contribute to the
# shared graph on the stable command. Pinning them keeps that graph warm:
# `receiver` comes from the publisher and receiver-indexer dev edges,
# `status` from the Status publisher's chain dependency, and publication
# test helpers from the publisher dev edges. Naming the chain reader on the
# stable command also enables its empty default feature; omitting that pin
# rebuilds the reader and its publisher dependents. Receiver indexing enables
# publisher `receiver-crypto`, which Transparent test-support then unifies
# into `transparent-shared`.
HINT_GRAPH_PINS = (
    'pir-publication/test-support',
    'zakura-pir-publisher/receiver-crypto',
    'zakura-server-chain/default',
    'zakura-server-chain/receiver',
    'zakura-server-chain/status',
)

PRODUCT_HOST_FEATURES = {
    'recovery-witness': 'pir-e2e-tests/recovery-witness',
    'enhance': 'pir-e2e-tests/enhance-fast',
    'transparent': 'pir-e2e-tests/transparent-tests',
    'status': 'pir-publisher/status-tests',
}

# A fast target that requires one of these is compiled only for a diff that
# touches that product. Shared crates never receive them.
PRODUCT_FEATURE_GATES = {
    'recovery-witness': 'recovery-witness',
    'enhance-fast': 'enhance',
    'enhance-tests': 'enhance',
    'transparent-tests': 'transparent',
    'status-tests': 'status',
    'wallet-recovery-tests': 'transparent',
}

PACKAGE_PRODUCTS = ('enhance', 'status', 'transparent', 'receiver', 'recovery-witness')
# These packages enable the chain reader's recovery adapter. Naming them on the
# stable command unifies that feature into every consumer and rebuilds the
# warm closure on the next diff that leaves them out.
RECOVERY_PACKAGES = frozenset({
    'recovery-witness-publisher',
    'recovery-witness-shared',
})


def product_of_package(package):
    """The product that owns this package, or None for a host or shared crate."""
    manifest = Path(package.get('manifest_path', ''))
    try:
        relative = manifest.resolve().relative_to(ROOT).as_posix()
    except ValueError:
        relative = manifest.as_posix().lstrip('/')
    parts = relative.split('/')
    if len(parts) >= 2 and parts[0] in {'src', 'tools'} and parts[1] in PACKAGE_PRODUCTS:
        return parts[1]
    name = package.get('name', '')
    for product in PACKAGE_PRODUCTS:
        if name.startswith(product + '-'):
            return product
    return None


def products_of_packages(names, packages_by_name):
    """Products named directly by this package list."""
    found = set()
    for name in names:
        package = packages_by_name.get(name)
        if package is None:
            continue
        product = product_of_package(package)
        if product in PRODUCT_HOST_FEATURES:
            found.add(product)
    return frozenset(found)


def feature_serves(feature, products):
    """Whether this feature belongs to one of the products being compiled."""
    gate = PRODUCT_FEATURE_GATES.get(str(feature).rsplit('/', 1)[-1])
    return gate is None or gate in products


def host_features_for(products, package_names):
    """Fixture features for the hint command. They must stay off the stable command.

    Transparent fast tests do not use `transparent-tests`: that feature enables
    publisher fixtures and compiles the same libraries again. History and detail
    are explicit features of the stable command, not of this one, and not of the
    host dev-dependency. Turning them on for the publisher binary links that
    library a second time. Status `status-tests` enables the chain node for
    fixture campaigns that fast does not run; qualification enables it. The
    Enhance hint target uses `enhance-fast`, not `enhance-tests`.
    """
    features = set()
    if 'pir-e2e-tests' in package_names and 'enhance' in products:
        features.add(PRODUCT_HOST_FEATURES['enhance'])
    return features


def products_for_host_path(package, path):
    """Products a changed host file needs, or None when the package is not a host.

    One test file selects the products that test asks for. A shared test helper
    selects every product the host's tests ask for. The host library selects none.
    """
    if package.get('name') not in HOST_PACKAGES:
        return None
    manifest_path = Path(package['manifest_path'])
    try:
        root = manifest_path.resolve().parent.relative_to(ROOT).as_posix()
    except ValueError:
        return set()
    data = tomllib.loads(manifest_path.read_text())
    matched, every = [], set()
    for test in data.get('test', []):
        gates = {PRODUCT_FEATURE_GATES[feature.rsplit('/', 1)[-1]]
                 for feature in test.get('required-features', [])
                 if feature.rsplit('/', 1)[-1] in PRODUCT_FEATURE_GATES}
        every |= gates
        test_path = test.get('path')
        if not test_path:
            continue
        repo_path = f'{root}/{test_path}'
        stem = repo_path[:-3] if repo_path.endswith('.rs') else repo_path
        if path == repo_path or path.startswith(stem + '/'):
            matched.append(gates)
    if path.startswith(root + '/src/recovery_witness/'):
        return {'recovery-witness'}
    if matched:
        return set().union(*matched)
    if path.startswith(root + '/tests/'):
        return every
    return set()


_TEST_ATTRIBUTE = re.compile(r'#\[(?:[\w:]+::)?test\b|#\[tokio::test\b')


def target_declares_tests(target):
    """Whether a binary's source contains a unit test.

    An empty harness still links the binary's whole dependency graph. Fast
    correctness compiles only binaries that declare a test. Missing source
    stays included so an unread target is not dropped. Qualification builds
    every binary on its own command.
    """
    src = target.get('src_path')
    if not src:
        return True
    path = Path(src)
    if not path.is_file():
        return True
    pending, seen = [path], set()
    while pending:
        current = pending.pop()
        if current in seen or not current.is_file():
            continue
        seen.add(current)
        text = current.read_text(encoding='utf-8', errors='replace')
        if _TEST_ATTRIBUTE.search(text):
            return True
        directory = current.parent
        for name in re.findall(
                r'(?m)^(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;', text):
            pending.append(directory / f'{name}.rs')
            pending.append(directory / name / 'mod.rs')
    return False


def test_names(binary, directory, *, ignored=False):
    options = ['--ignored'] if ignored else []
    listing = subprocess.check_output([binary, *options, '--list'], cwd=directory,
                                      text=True, **inherited_fds())
    return {line[:-6] for line in listing.splitlines() if line.endswith(': test')}


# These cases call Generation::prepare or the shared cached generation.
# Everything else under status:: drives authority, polling, or admission
# and must not sit in that multi-gigabyte process.
LIGHT_QUERY_PREFIXES = (
    'config::',
    'hold::',
    'host::',
    'public::',
    'readiness::',
)
PREPARED_STATUS_CASES = frozenset({
    'status::sync::tests::a_recovery_during_loading_discards_the_old_candidate_without_panicking',
    'status::sync::tests::an_authority_conflict_reuses_loaded_work_but_requires_a_new_live_answer',
    'status::sync::tests::metadata_only_refresh_reuses_verified_material_under_live_authority',
    'status::sync::tests::resumed_candidates_are_rejected_after_withdrawal',
    'status::sync::tests::router_commits_its_workers_retained_predecessor_and_releases_the_worker',
    'status::sync::tests::router_defers_when_worker_advanced_past_the_observed_envelope',
    'status::sync::tests::router_rebinds_loaded_material_to_its_workers_fresh_metadata',
})


def prepared_status_case(name):
    return name.startswith('status::wallet_tests::') or name in PREPARED_STATUS_CASES


def bounded_programs(program, names):
    """Partition large unit executables without increasing the process limit.

    Exact filters are a disjoint cover of discovery, including ignored cases.
    Each process retains immutable fixture reuse across dozens of cases. Keep
    the small-runner publisher protection and real HTTP integrations intact.
    """
    group = 48
    status = {name for name in names if name.startswith('status::')}
    if (program.get('package') == 'pir-query-server' and status
            and not program['integration'] and not program['exclusive']):
        prepared = sorted(name for name in status if prepared_status_case(name))
        light = sorted(status - set(prepared))
        remaining = sorted(names - status)
        # Cheap host cases do not hold the query server's native fixtures.
        # Keep them off the heavy chain so they can overlap Enhance.
        light_host = [name for name in remaining if name.startswith(LIGHT_QUERY_PREFIXES)]
        heavy_remaining = [name for name in remaining if name not in set(light_host)]
        # heavy is per partition. The prepared generation stays on the heavy
        # chain. Authority and polling stay light so they can overlap Enhance.
        groups = []
        if heavy_remaining:
            groups.append((heavy_remaining, bool(program.get('heavy'))))
        if prepared:
            groups.append((prepared, True))
        if light:
            groups.append((light, False))
        if light_host:
            groups.append((light_host, False))
        return [dict(program, args=[*program['args'], '--exact', *cases],
                     case_count=len(cases), heavy=heavy)
                for cases, heavy in groups if cases]
    if program['integration'] or program['exclusive'] or len(names) <= group:
        return [program]
    lanes = min(3, (len(names) + group - 1) // group)
    # Two receiver-indexer lanes are about a minute of wall and finish the
    # pool. A list that is already split can use the third process on the
    # 8-core runner; smaller hosts keep the wider groups.
    if (program.get('package') == 'receiver-indexer' and lanes > 1
            and available_cpus() >= 8):
        lanes = 3
    ordered = sorted(names)
    distribution = [name for name in ordered
                    if name.startswith('history::controller::distribution_tests::')]
    if program.get('package') == 'transparent-publisher' and distribution:
        # These cases share expensive immutable native producer bytes. Keep
        # them in one process; each consumer still has its own files and HTTP.
        remaining = sorted(names - set(distribution))
        other_lanes = lanes - 1
        partitions = [distribution, *[remaining[index::other_lanes]
                                     for index in range(other_lanes)]]
    else:
        partitions = [ordered[index::lanes] for index in range(lanes)]
    partitions = [cases for cases in partitions if cases]
    assert sum(map(len, partitions)) == len(names)
    assert set().union(*map(set, partitions)) == set(names)
    return [dict(program, args=[*program['args'], '--exact', *cases],
                 case_count=len(cases)) for cases in partitions]


def recovery_target_dir(environment=None):
    """Cargo target that holds recovery-witness feature unification.

    The stable fast target must keep one feature set. Recovery enables the
    chain reader, wallet client and both hosts with recovery-witness, which
    would otherwise rebuild that closure on the following run.
    """
    env = os.environ if environment is None else environment
    base = Path(env.get('CARGO_TARGET_DIR', ROOT / 'target'))
    return base.parent / f'{base.name}-recovery-witness'


def hint_target_dir(environment=None):
    """Cargo target that holds the Enhance hint feature unification.

    The hint command enables the query host's Enhance and Status roles. Those
    features rebuild the chain reader, so that compile stays off both the
    stable target and the recovery target.
    """
    env = os.environ if environment is None else environment
    base = Path(env.get('CARGO_TARGET_DIR', ROOT / 'target'))
    return base.parent / f'{base.name}-hint'


LOCK_STAMP = '.wallet-pir-lock'


def lock_digest(root=ROOT):
    """Identity of the locked dependency graph the fast targets compiled."""
    return hashlib.sha256((root / 'Cargo.lock').read_bytes()).hexdigest()


def _target_lock_stale(destination, root):
    stamp = destination / LOCK_STAMP
    if not stamp.is_file():
        return False
    try:
        return stamp.read_text().strip() != lock_digest(root)
    except OSError:
        return True


def side_lock_stale(environment=None, root=ROOT):
    """True when a side target was compiled against a different lockfile.

    A missing stamp keeps the warm overlap: the first run after this check
    records the lockfile, and later lockfile changes rebuild the stable graph
    before the side commands reuse those artifacts.
    """
    env = os.environ if environment is None else environment
    return (_target_lock_stale(recovery_target_dir(env), root)
            or _target_lock_stale(hint_target_dir(env), root))


def write_side_lock_stamp(environment=None, root=ROOT):
    env = os.environ if environment is None else environment
    digest = lock_digest(root) + '\n'
    for destination in (recovery_target_dir(env), hint_target_dir(env)):
        destination.mkdir(parents=True, exist_ok=True)
        (destination / LOCK_STAMP).write_text(digest)


def prepare_side_target(destination, environment=None):
    """Create one side target, seeding it from the warm stable target once."""
    env = os.environ if environment is None else environment
    destination = Path(destination)
    if destination.is_symlink():
        raise ValueError(f'side target must be a real directory: {destination}')
    fingerprints = destination / 'release-fast' / '.fingerprint'
    if fingerprints.is_dir():
        return destination
    source = Path(env.get('CARGO_TARGET_DIR', ROOT / 'target'))
    destination.parent.mkdir(parents=True, exist_ok=True)
    if source.is_dir() and not source.is_symlink():
        shutil.copytree(source, destination, dirs_exist_ok=True, symlinks=True)
    else:
        destination.mkdir(parents=True, exist_ok=True)
    incremental = destination / 'release-fast' / 'incremental'
    if incremental.is_dir() and not incremental.is_symlink():
        shutil.rmtree(incremental)
    return destination


def prepare_recovery_target(environment=None):
    """Create the recovery target, seeding it from the warm stable target once."""
    return prepare_side_target(recovery_target_dir(environment), environment)


def prepare_hint_target(environment=None):
    """Create the hint target, seeding it from the previous side target once.

    Hint builds used to share the recovery target. Copying that directory keeps
    the warm hint artifacts; the stable target has a different feature set.
    """
    env = os.environ if environment is None else environment
    destination = hint_target_dir(env)
    if destination.is_symlink():
        raise ValueError(f'side target must be a real directory: {destination}')
    fingerprints = destination / 'release-fast' / '.fingerprint'
    if fingerprints.is_dir():
        return destination
    recovery = recovery_target_dir(env)
    if (recovery / 'release-fast' / '.fingerprint').is_dir() and not recovery.is_symlink():
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(recovery, destination, dirs_exist_ok=True, symlinks=True)
        incremental = destination / 'release-fast' / 'incremental'
        if incremental.is_dir() and not incremental.is_symlink():
            shutil.rmtree(incremental)
        return destination
    return prepare_side_target(destination, env)


def stable_target_dir(environment=None):
    env = os.environ if environment is None else environment
    return Path(env.get('CARGO_TARGET_DIR', ROOT / 'target'))


def snapshot_target(source, destination):
    """Copy one Cargo target directory, replacing any previous snapshot."""
    source = Path(source)
    destination = Path(destination)
    if destination.is_symlink() or source.is_symlink():
        raise ValueError(f'Cargo target snapshot must be a real directory: {source} -> {destination}')
    if destination.exists():
        shutil.rmtree(destination)
    if source.is_dir():
        shutil.copytree(source, destination, symlinks=True)
    else:
        destination.mkdir(parents=True, exist_ok=True)
    return destination


def restore_target(snapshot, destination):
    """Put a previously snapshotted Cargo target back in place."""
    return snapshot_target(snapshot, destination)


def relocate_executables(artifacts, source, destination):
    """Point collected test binaries at the directory that will keep them."""
    source = str(Path(source))
    destination = str(Path(destination))
    relocated = []
    for artifact in artifacts:
        item = dict(artifact)
        executable = item.get('executable')
        prefix = source + os.sep
        if executable and executable.startswith(prefix):
            item['executable'] = destination + executable[len(source):]
        relocated.append(item)
    return relocated


def preserve_query_server():
    """Copy the stable query host before a later command replaces it.

    Cargo writes one `pir-query-server` path per profile. The hint command
    builds that host again without history and detail, and operator tests from
    the stable command spawn whatever file is there.
    """
    target = Path(os.environ.get('CARGO_TARGET_DIR', ROOT / 'target'))
    binary = target / 'release-fast' / 'pir-query-server'
    if not binary.is_file():
        raise FileNotFoundError(f'stable query server binary is missing: {binary}')
    # Keep the copy on the target filesystem. A TMPDIR noexec mount would make
    # the preserved host unusable, and this directory is not a Cargo output.
    directory = Path(tempfile.mkdtemp(prefix='.query-server-stable-', dir=binary.parent))
    copy = directory / binary.name
    shutil.copy2(binary, copy)
    return copy


def query_server_bin_env(package, target_name, command_index, preserved):
    """Environment that keeps stable operator tests on the preserved host."""
    if preserved is None or command_index != 0:
        return None
    if package != 'pir-query-server' or target_name != 'operator':
        return None
    return {'WALLET_PIR_QUERY_SERVER_BIN': str(preserved)}


def _compile_command(group, options, *, lib=False, bins=True, integrations=True):
    """One cargo test --no-run for a feature-stable package group.

    `--lib` builds a harness for every named library, including libraries with
    `test = false`. Library tests therefore compile in a second command that
    names only packages whose library still has `test = true`.
    """
    if not group['names']:
        return None
    wants_lib = lib and 'lib' in group['kinds']
    wants_bins = bins and 'bin' in group['kinds']
    wants_integrations = integrations and group['integrations']
    if not wants_lib and not wants_bins and not wants_integrations:
        return None
    command = ['cargo', 'test', '--locked', '--profile', 'release-fast', '--no-run', *options]
    for name in sorted(group['names']):
        command += ['-p', name]
    if wants_lib:
        command.append('--lib')
    # --bins also links harnesses for binaries that contain no tests. Name the
    # bins that declare one. With no skip, keep --bins so an unreadable target
    # stays fail-open.
    if wants_bins:
        skipped_any = any(skipped for skipped, _included in group['bins'])
        if skipped_any:
            included = sorted({bin_name for _skipped, names in group['bins'] for bin_name in names})
            for bin_name in included:
                command += ['--bin', bin_name]
        else:
            command.append('--bins')
    if wants_integrations:
        command += [arg for target in sorted(group['integrations']) for arg in ('--test', target)]
    if group['features']:
        command += ['--features', ','.join(sorted(group['features']))]
    return command


def _lib_test_command(group, lib_packages, options):
    """Compile library unit tests without naming libraries that set test = false."""
    names = sorted(set(lib_packages) & set(group['names']))
    if not names:
        return None
    command = ['cargo', 'test', '--locked', '--profile', 'release-fast', '--no-run', *options]
    for name in names:
        command += ['-p', name]
    command.append('--lib')
    if group['features']:
        command += ['--features', ','.join(sorted(group['features']))]
    return command


def execute(selected, *, offline=False, compile_only=False, jobs=3,
            additional_features=(), environment=None, case_log=None, enforce_budget=True,
            products=None, before_tests=None):
    from integration_tests import inventory
    if any(feature.rsplit('/', 1)[-1] == 'cuda' for feature in additional_features):
        raise ValueError('ordinary CPU correctness cannot enable CUDA')
    if any(feature.rsplit('/', 1)[-1] == 'qualification-tests' for feature in additional_features):
        raise ValueError('ordinary correctness cannot enable qualification test campaigns')
    registry = inventory()
    slow = json.loads((ROOT / 'tools/ci/slow-tests.json').read_text())
    options = ['--offline'] if offline else []
    metadata = json.loads(subprocess.check_output(
        ['cargo', 'metadata', '--locked', '--no-deps', '--format-version=1', *options],
        cwd=ROOT, env=environment, **inherited_fds()))
    run_packages = set(selected)
    by_name = {p['name']: p for p in metadata['packages']}
    if products is None:
        products = products_of_packages(run_packages, by_name)
    else:
        unknown = set(products) - set(PRODUCT_HOST_FEATURES)
        if unknown:
            raise ValueError('unknown host products: ' + ', '.join(sorted(unknown)))
        products = frozenset(products)
    compile_packages = compile_roots(run_packages, set(by_name))
    packages = {p['id']: p for p in metadata['packages'] if p['name'] in compile_packages}
    if {p['name'] for p in packages.values()} != compile_packages:
        raise ValueError('selected fast packages are missing from Cargo metadata')

    def integration_allowed(name, target):
        matches = [item for item in by_name[name]['targets']
                   if item['name'] == target and 'test' in item.get('kind', [])]
        if not matches:
            return True
        allowed = products if name in HOST_PACKAGES else frozenset()
        return all(feature_serves(feature, allowed) for feature in matches[0].get('required-features', []))

    compile_integrations = {(name, target) for name in compile_packages
                            for target in registry.get(name, {}).get('fast', [])
                            if integration_allowed(name, target)}
    # ci_hint enables enhance-fast. That feature stays on its own command so
    # the stable command can keep a feature set that does not change with the
    # diff. History and detail are not on this command.
    expected_integrations = {item for item in compile_integrations if item[0] in run_packages}
    integration_names = {target for _, target in compile_integrations}
    hint = ('pir-e2e-tests', 'ci_hint')
    recovery = ('pir-e2e-tests', 'recovery_follow')
    compile_hint = hint in compile_integrations
    compile_recovery = recovery in compile_integrations
    compile_integrations.difference_update({hint, recovery})
    # Name collisions are checked for every compiled root. Campaign targets of
    # an anchor must not be pulled in by another package's fast name.
    collisions = {(name, target) for name in compile_packages
                  for target in registry.get(name, {}).get('full', [])
                  if target in integration_names}
    if collisions:
        raise ValueError(f'fast target names also select campaign targets: {sorted(collisions)}')
    stable = dict(features=set(), kinds=set(), bins=[], integrations=set(), names=set())
    lib_test_packages = set()
    expected_units = set()
    for package in packages.values():
        name = package['name']
        recovery_package = name in RECOVERY_PACKAGES
        group = stable
        if not recovery_package:
            group['names'].add(name)
        # Chain-node fixture features stay off this command. An Enhance diff
        # and a Transparent diff must compile the same roots and features.
        allowed = frozenset()
        classified = {f for entry in slow.get(name, {}).values() if isinstance(entry, dict)
                      for f in entry.get('features', [])}
        units = [t for t in package['targets'] if t.get('test', True)
                 and set(t['kind']) & {'lib', 'bin'}]
        enabled = classified | {f for t in units for f in t.get('required-features', []) if f == 'cli'}
        for target in package['targets']:
            if (name, target['name']) in compile_integrations and 'test' in target['kind']:
                enabled.update(feature for feature in target.get('required-features', [])
                               if feature_serves(feature, allowed))
        if any(f.rsplit('/', 1)[-1] in {'native-reinspiring', 'cuda'} for f in enabled):
            raise ValueError(f'{name}: CPU fast builds must keep reference arithmetic separate from native/CUDA features')
        if not recovery_package:
            group['features'].update(f if '/' in f else f'{name}/{f}' for f in enabled
                                    if feature_serves(f, allowed))
        included_bins, skipped_bin = [], False
        for target in units:
            if not set(target.get('required-features', [])) <= enabled:
                continue
            if 'bin' in target['kind'] and not target_declares_tests(target):
                skipped_bin = True
                continue
            if not recovery_package:
                group['kinds'].update(set(target['kind']) & {'lib', 'bin'})
                if 'lib' in target['kind']:
                    lib_test_packages.add(name)
            if name in run_packages:
                expected_units.add((name, target['name']))
            if 'bin' in target['kind']:
                included_bins.append(target['name'])
        if not recovery_package:
            group['bins'].append((skipped_bin, included_bins))
            group['integrations'].update(target for pkg, target in compile_integrations if pkg == name)
    for feature in additional_features:
        if feature.rsplit('/', 1)[-1] == 'enhance-fast':
            continue
        if feature_serves(feature, frozenset()) or feature_serves(feature, products):
            stable['features'].add(feature)
    # History and detail are constant on this command. The dev-dependency does
    # not enable them, and ci_smoke only names history.
    if 'pir-query-server' in stable['names']:
        stable['features'].update(TRANSPARENT_QUERY_ROLES)
        stable['features'].add('pir-query-server/receiver')
    commands = []
    command = _compile_command(stable, options, lib=False, bins=True, integrations=True)
    if command:
        commands.append(command)
    lib_command = _lib_test_command(stable, lib_test_packages, options)
    if lib_command:
        commands.append(lib_command)
    # History and detail distribution tests need publisher fixtures, which link
    # the query host. Keep that link off the stable command so the shared
    # closure stays warm, and compile those library tests on their own command.
    fixtures_command_index = None
    if 'transparent-publisher' in compile_packages:
        fixtures_command_index = len(commands)
        commands.append(['cargo', 'test', '--locked', '--profile', 'release-fast', '--no-run',
                         *options, '-p', 'transparent-publisher', '--lib',
                         '--features', 'transparent-publisher/fixtures',
                         '--jobs', '4'])
    hint_command_index = None
    if compile_hint:
        # Ungated extra features (the native correctness profile) stay visible
        # to this target. Fast feedback passes none, so the oracle stays on the
        # reference profile. History and detail stay off: this rustc is Enhance
        # and Status only.
        features = set(host_features_for(frozenset({'enhance'}), {'pir-e2e-tests'}))
        features.update(feature for feature in additional_features
                        if feature_serves(feature, frozenset())
                        and feature not in TRANSPARENT_QUERY_ROLES)
        features.update(HINT_HOST_ROLES)
        features.update(stable['features'] - set(TRANSPARENT_QUERY_ROLES))
        features.update(HINT_GRAPH_PINS)
        # Link only the two harnesses this feature set exists for. Naming every
        # stable root here rebuilt transparent-publisher, status-publisher,
        # receiver-indexer, transparent-tools and enhance-publisher, because
        # the swapped host features changed their unit fingerprints. The pins
        # above keep the shared crates on the stable feature set.
        hint_packages = ['pir-e2e-tests', 'pir-query-server']
        # `--lib` stays on this command with the hint targets. A tests-only
        # hint compile drops the query host's library dev-dependencies, which
        # rebuilds reqwest and the wallet client and leaves the fast job on
        # the plain three-minute budget. The empty end-to-end harness is the
        # cost of keeping that graph warm.
        hint_command_index = len(commands)
        commands.append(['cargo', 'test', '--locked', '--profile', 'release-fast', '--no-run', *options,
                         *[arg for name in hint_packages for arg in ('-p', name)],
                         '--lib', '--test', 'ci_hint', '--test', 'operator',
                         '--features', ','.join(sorted(features)),
                         '--jobs', '4'])
    recovery_libs = sorted(RECOVERY_PACKAGES & run_packages)
    recovery_command_index = None
    if compile_recovery or recovery_libs:
        # Keep the simulated node and the two recovery hosts out of other products' builds.
        # A shared diff can select one recovery package without enabling the
        # recovery-witness host feature. Naming only that package rebuilds the
        # side target's third-party graph. Always compile the same recovery
        # command; execution still runs only the selected packages and targets.
        recovery_command_index = len(commands)
        command = ['cargo', 'test', '--locked', '--profile', 'release-fast', '--no-run', *options]
        for name in ['pir-e2e-tests', *sorted(RECOVERY_PACKAGES)]:
            command += ['-p', name]
        command += ['--lib', '--test', 'recovery_follow',
                    '--features', PRODUCT_HOST_FEATURES['recovery-witness'],
                    '--jobs', '2']
        commands.append(command)
        for package in metadata['packages']:
            if package['name'] in RECOVERY_PACKAGES or package['name'] == 'pir-e2e-tests':
                packages[package['id']] = package
    if not commands:
        return
    # Qualification controls cannot expand a routine correctness fixture.
    env = {key: value for key, value in (os.environ if environment is None else environment).items() if not key.startswith('QUALIFY_')}
    run(['cargo', 'fmt', '--all', '--check'], env=env, stage='format')
    artifacts = []
    preserved = None
    side_pool = None
    side_futures = []
    # Fixtures run before recovery on the shared side target. Recovery rebuilds
    # the chain reader with recovery-witness; compiling fixtures afterwards
    # rebuilt that reader again and stretched the warm Fast checks compile.
    # The hint command has its own target, so it overlaps that side compile
    # instead of waiting for recovery to finish.
    recovery_indices = [index for index in (
        fixtures_command_index, recovery_command_index)
                        if index is not None]
    hint_indices = [hint_command_index] if hint_command_index is not None else []
    side_indices = recovery_indices + hint_indices
    try:
        # A lockfile change leaves the side targets on the previous graph.
        # Rebuild the stable artifacts first, then copy them, so recovery,
        # fixtures and the hint command do not compile those crates again.
        refresh_side = bool(side_indices) and side_lock_stale(env)

        def compile_indices(indices, side_env):
            collected = []
            for index in indices:
                batch = run(commands[index], env=side_env, stage='compile:fast',
                            collect_tests=not compile_only, test_details=True) or []
                for artifact in batch:
                    artifact['command_index'] = index
                collected.extend(batch)
            return collected

        def install_side_artifacts(side_artifacts, side_dir):
            if side_dir.is_symlink():
                raise ValueError(f'side target must be a real directory: {side_dir}')
            snapshot_target(stable_target_dir(env), side_dir)
            incremental = side_dir / 'release-fast' / 'incremental'
            if incremental.is_dir() and not incremental.is_symlink():
                shutil.rmtree(incremental)
            return relocate_executables(side_artifacts, stable_target_dir(env), side_dir)

        if side_indices and not refresh_side:
            side_pool = ThreadPoolExecutor(max_workers=2)
            if recovery_indices:
                def compile_recovery():
                    side_dir = prepare_recovery_target(env)
                    return compile_indices(recovery_indices, dict(env, CARGO_TARGET_DIR=str(side_dir)))
                side_futures.append(side_pool.submit(compile_recovery))
            if hint_indices:
                def compile_hint():
                    hint_dir = prepare_hint_target(env)
                    return compile_indices(hint_indices, dict(env, CARGO_TARGET_DIR=str(hint_dir)))
                side_futures.append(side_pool.submit(compile_hint))
        for index, command in enumerate(commands):
            if index in side_indices:
                continue
            batch = run(command, env=env, stage='compile:fast', collect_tests=not compile_only,
                        test_details=True) or []
            for artifact in batch:
                artifact['command_index'] = index
            artifacts.extend(batch)
        if refresh_side:
            # Compile the side commands in the warm stable directory, keep
            # those executables on their side targets, then restore the stable
            # artifacts for this run and the next one.
            stable = stable_target_dir(env)
            snapshot = stable.parent / f'{stable.name}-stable-snapshot'
            snapshot_target(stable, snapshot)
            try:
                if recovery_indices:
                    artifacts.extend(install_side_artifacts(
                        compile_indices(recovery_indices, env), recovery_target_dir(env)))
                    restore_target(snapshot, stable)
                if hint_indices:
                    artifacts.extend(install_side_artifacts(
                        compile_indices(hint_indices, env), hint_target_dir(env)))
            finally:
                restore_target(snapshot, stable)
                shutil.rmtree(snapshot, ignore_errors=True)
        else:
            for future in side_futures:
                artifacts.extend(future.result() or [])
            side_futures = []
        if side_indices:
            write_side_lock_stamp(env)
        if compile_only:
            return
        _execute_programs(
            artifacts, packages, run_packages, slow, expected_integrations, expected_units,
            preserved, env, jobs, case_log, enforce_budget, before_tests)
    finally:
        for future in side_futures:
            try:
                future.result()
            except Exception:
                if sys.exc_info()[0] is None:
                    raise
        if side_pool is not None:
            side_pool.shutdown(wait=True)
        if preserved is not None:
            shutil.rmtree(preserved.parent, ignore_errors=True)


def _execute_programs(artifacts, packages, run_packages, slow, expected_integrations, expected_units,
                      preserved, env, jobs, case_log, enforce_budget, before_tests):
    programs = []
    actual_integrations, actual_units = set(), set()
    discovered_units = {name: set() for name in run_packages}
    # Unit cases already run by an earlier command's program for the same target.
    covered_units = {}
    seen = set()
    fixture_libs = {
        artifact['package_id']
        for artifact in artifacts
        if 'lib' in artifact.get('target', {}).get('kind', [])
        and 'fixtures' in artifact.get('features', [])
    }
    for artifact in artifacts:
        binary = artifact['executable']
        if binary in seen:
            continue
        seen.add(binary)
        # The fixtures harness already contains the publisher's ordinary
        # library cases. Running both binaries would repeat those cases.
        if (artifact['package_id'] in fixture_libs
                and 'lib' in artifact.get('target', {}).get('kind', [])
                and 'fixtures' not in artifact.get('features', [])):
            continue
        package = packages.get(artifact['package_id'])
        if package is None:
            raise ValueError('Cargo returned a test from an unselected package')
        name = package['name']
        if 'qualification-tests' in artifact.get('features', []):
            raise ValueError(f'{name}: qualification test campaigns leaked into ordinary correctness')
        # Anchors keep the dev-dependency feature closure compiled. Their
        # programs are not part of this affected run.
        if name not in run_packages:
            continue
        target = artifact['target']
        integration = 'test' in target['kind']
        identity = (name, target['name'])
        directory = str(Path(package['manifest_path']).parent)
        names = test_names(binary, directory)
        if integration:
            # The recovery command always links recovery_follow so the side
            # target stays warm. A shared diff does not run that host fixture.
            if identity not in expected_integrations:
                if identity == ('pir-e2e-tests', 'recovery_follow'):
                    continue
            actual_integrations.add(identity)
            if not names - test_names(binary, directory, ignored=True):
                raise ValueError(f'{name}/{target["name"]}: no enabled, unignored fast tests')
        else:
            if not set(target['kind']) & {'lib', 'bin'}:
                raise ValueError(f'unexpected fast test target kind: {target["kind"]}')
            actual_units.add(identity)
            discovered_units[name].update(names)
        exclusions = [] if integration else list(slow.get(name, {}))
        # A later command that rebuilds the same harness repeats its cases.
        # Run only the new ones.
        unit = None if integration else (name, target['name'], tuple(target['kind']))
        repeated = set() if unit is None else names & covered_units.get(unit, set())
        if unit is not None:
            covered_units.setdefault(unit, set()).update(names)
        if repeated:
            names = names - repeated
            if not names:
                continue
        exclusive, lead = pool_flags(name, target['kind'], identity)
        program = dict(executable=binary, directory=directory, package=name,
                             version=package['version'],
                             integration=integration,
                             # Only the shared Status fixture stays exclusive on
                             # the fast runner; the host's other roles join the
                             # ordinary pool. Hint and Enhance publication lead
                             # that pool there and still run before it below
                             # eight CPUs.
                             exclusive=exclusive,
                             lead=lead,
                             # A later command's new cases are a few seconds of the
                             # same harness; only the full run holds every fixture.
                             heavy=not integration and not repeated and memory_heavy(name, target['kind']),
                             case_count=len(names),
                             args=[arg for case in exclusions for arg in ('--skip', case)])
        bin_env = query_server_bin_env(
            name, target['name'], artifact.get('command_index', 0), preserved)
        if bin_env:
            program['env'] = bin_env
        if repeated:
            parts = [dict(part, args=[*part['args'], '--exact', *sorted(names)])
                     if '--exact' not in part['args'] else part
                     for part in bounded_programs(program, names)]
        else:
            parts = bounded_programs(program, names)
        programs.extend(isolate_status_fixture(parts, name, target['kind'], names))
    if actual_integrations != expected_integrations or expected_units - actual_units:
        raise ValueError(f'fast test executables mismatch: missing_units={sorted(expected_units-actual_units)}, '
                         f'missing_integrations={sorted(expected_integrations-actual_integrations)}, '
                         f'extra_integrations={sorted(actual_integrations-expected_integrations)}')
    # The affected package may have no fast tests. The stable feature roots were
    # still compiled above; there is nothing further to execute.
    if not programs:
        return
    for name, discovered in discovered_units.items():
        stale = set(slow.get(name, {})) - discovered
        if stale:
            raise ValueError(f'{name}: stale slow-test classification: {sorted(stale)}')
    # On a 4-core runner the publisher is exclusive and finishes before this
    # pool. On more cores it follows the lead programs. HTTP programs are next.
    programs.sort(key=program_order)
    run(['python3', 'tools/ci/reclaim-build-cache.py'], env=env, stage='reclaim')
    with tempfile.TemporaryDirectory(prefix='wallet-pir-fast-tests-') as directory:
        root = Path(directory)
        plan = root / 'programs.json'
        plan.write_text(json.dumps(programs))
        cache = root / 'public-fixtures'
        cache.mkdir()
        env['WALLET_PIR_TEST_RUNTIME_CACHE'] = str(cache)
        env['WALLET_PIR_ENFORCE_BUDGET'] = '1' if enforce_budget else '0'
        cases = Path(case_log) if case_log is not None else root / 'cases.jsonl'
        env['WALLET_PIR_CASE_LOG'] = str(cases)
        try:
            if before_tests is not None:
                before_tests()
            run(['python3', 'tools/ci/unit_tests.py', str(plan), '--budget', '--jobs', str(jobs),
                 '--heavy-slots', str(heavy_slots(jobs))],
                env=env, stage='tests:fast-programs')
        finally:
            timings = [json.loads(line) for line in cases.read_text().splitlines()] if cases.exists() else []
            timings = [case for case in timings if case.get("executable")]
            print('CI_FAST_CASES ' + json.dumps(dict(
                completed=len(timings),
                slowest=sorted(timings, key=lambda case: case['seconds'], reverse=True)[:15])), flush=True)
