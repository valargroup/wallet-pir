"""Batching must preserve target coverage, exclusions and Cargo's runtime contract."""
import copy
import json
import io
import threading
import tomllib
from contextlib import redirect_stdout
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools/ci'))
import fast_build
import integration_tests


class FastBuildTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        self.packages = []
        self.artifacts = []
        for name in ['a', 'b']:
            directory = root / name
            directory.mkdir()
            targets = [dict(name=name, kind=['lib']), dict(name='smoke', kind=['test']),
                       dict(name='campaign', kind=['test'])]
            if name == 'a':
                targets.append(dict(name='client', kind=['bin'], **{'required-features': ['cli']}))
            package = dict(id=name, name=name, version='1.0.0',
                           manifest_path=str(directory / 'Cargo.toml'), targets=targets)
            self.packages.append(package)
            for target in targets:
                if target['name'] != 'campaign':
                    self.artifacts.append(dict(package_id=name, target=target,
                                               executable=f'/fixture/{name}-{target["name"]}'))
        self.registry = {name: dict(fast=['smoke'], full=['campaign']) for name in ['a', 'b']}
        self.slow = {'a': {'slow': dict(features=['reqwest'], reason='Real compatibility oracle.')}}
        self.listings = {artifact['executable']: {'fast', 'slow'} for artifact in self.artifacts}
        self.ignored = {}
        self.calls, self.plans = [], []

    def execute(self, *, compile_only=False, jobs=2, cpus=4, selected=None, **options):
        original_read = Path.read_text

        def read(path, *args, **kwargs):
            if path == ROOT / 'tools/ci/slow-tests.json':
                return json.dumps(self.slow)
            return original_read(path, *args, **kwargs)

        def output(command, **kwargs):
            if command[:2] == ['cargo', 'metadata']:
                return json.dumps(dict(packages=self.packages)).encode()
            names = self.ignored.get(command[0], set()) if '--ignored' in command else self.listings[command[0]]
            return ''.join(f'{name}: test\n' for name in sorted(names))

        def run(command, **kwargs):
            self.calls.append((command, kwargs))
            if command[:2] == ['cargo', 'test']:
                return copy.deepcopy(self.artifacts)
            if command[:2] == ['python3', 'tools/ci/unit_tests.py']:
                self.plans.append(json.loads(Path(command[2]).read_text()))
                self.assertTrue(Path(kwargs['env']['WALLET_PIR_TEST_RUNTIME_CACHE']).is_dir())

        with patch.object(fast_build, 'available_cpus', return_value=cpus), \
                patch.object(integration_tests, 'inventory', return_value=self.registry), \
                patch.object(Path, 'read_text', autospec=True, side_effect=read), \
                patch.object(fast_build.subprocess, 'check_output', side_effect=output), \
                patch.object(fast_build, 'run', side_effect=run), \
                patch.dict(os.environ, QUALIFY_PUBLICATIONS='100000',
                           CARGO_TARGET_DIR=str(Path(self.directory.name) / 'target')), redirect_stdout(io.StringIO()):
            fast_build.execute(selected if selected is not None else [p['name'] for p in self.packages],
                               offline=True, compile_only=compile_only, jobs=jobs, **options)

    def test_large_unit_partitions_cover_each_discovered_case_exactly_once(self):
        names = {f'module::case_{index:03}' for index in range(137)}
        program = dict(integration=False, exclusive=False, args=[], case_count=len(names))
        shards = fast_build.bounded_programs(program, names)
        self.assertEqual(len(shards), 3)
        actual = [case for shard in shards for case in shard['args'][1:]]
        self.assertEqual(set(actual), names)
        self.assertEqual(len(actual), len(names))
        self.assertTrue(all(shard['args'][0] == '--exact' for shard in shards))
        self.assertLessEqual(max(shard['case_count'] for shard in shards), 46)
        for key in ('integration', 'exclusive'):
            guarded = dict(program, **{key: True})
            self.assertEqual(fast_build.bounded_programs(guarded, names), [guarded])

    def test_publisher_distribution_consumers_share_one_producer_process(self):
        distribution = {f'history::controller::distribution_tests::manager_tests::case_{index}'
                        for index in range(40)}
        names = distribution | {f'other::case_{index}' for index in range(102)}
        program = dict(package='transparent-publisher', integration=False,
                       exclusive=False, args=[], case_count=len(names))
        shards = fast_build.bounded_programs(program, names)
        self.assertEqual(len(shards), 3)
        self.assertEqual(set(shards[0]['args'][1:]), distribution)
        actual = [case for shard in shards for case in shard['args'][1:]]
        self.assertCountEqual(actual, names)
        self.assertTrue(all(shard['args'][0] == '--exact' for shard in shards))
        only_distribution = {f'history::controller::distribution_tests::case_{index}'
                             for index in range(60)}
        [shard] = fast_build.bounded_programs(program, only_distribution)
        self.assertCountEqual(shard['args'][1:], only_distribution)

    def test_status_cases_share_one_process_and_preserve_other_roles(self):
        status_names = {f'status::sync::tests::case_{index:02d}' for index in range(37)}
        other_names = {f'transparent::validation::tests::case_{index:02d}' for index in range(60)}
        program = dict(package='pir-query-server', integration=False, exclusive=False,
                       args=[], case_count=len(status_names | other_names))
        for cpus in (3, 8):
            with self.subTest(cpus=cpus), patch.object(fast_build, 'available_cpus', return_value=cpus):
                parts = fast_build.bounded_programs(program, status_names | other_names)
                parts = fast_build.isolate_status_fixture(parts, 'pir-query-server', ['lib'],
                                                       status_names | other_names)
            self.assertEqual(len(parts), 2)
            self.assertCountEqual(parts[0]['args'][1:], other_names)
            self.assertFalse(parts[0].get('exclusive'))
            self.assertCountEqual(parts[1]['args'][1:], status_names)
            self.assertEqual(bool(parts[1].get('exclusive')), cpus < 8)
        [part] = fast_build.bounded_programs(program, status_names)
        self.assertCountEqual(part['args'][1:], status_names)
        self.assertFalse(part['heavy'])

    def test_prepared_status_stays_heavy_and_authority_cases_stay_light(self):
        prepared = {
            'status::wallet_tests::independent_status_wallet_decrypts_http_and_rejects_invalid_envelopes',
            'status::sync::tests::metadata_only_refresh_reuses_verified_material_under_live_authority',
        }
        light = {'status::sync::tests::status_polling_reserves_time_for_a_fresh_handover',
                 'status::admission::tests::bounded_queue_cancellation_timeout_and_recovery'}
        other = {f'transparent::case_{index}' for index in range(4)}
        program = dict(package='pir-query-server', integration=False, exclusive=False,
                       args=[], heavy=True, case_count=len(prepared | light | other))
        parts = fast_build.bounded_programs(program, prepared | light | other)
        self.assertEqual(len(parts), 3)
        by_heavy = {}
        for part in parts:
            by_heavy.setdefault(part['heavy'], set()).update(part['args'][1:])
        self.assertEqual(by_heavy[True], other | prepared)
        self.assertEqual(by_heavy[False], light)
        self.assertEqual(sum(part['case_count'] for part in parts), len(prepared | light | other))

    def test_cgroup_quota_bounds_available_cpus(self):
        root = Path(self.directory.name) / 'cgroup'
        leaf = root / 'slice' / 'task.service'
        leaf.mkdir(parents=True)
        (root / 'cpu.max').write_text('max 100000\n')
        (root / 'slice' / 'cpu.max').write_text('600000 100000\n')
        (leaf / 'cpu.max').write_text('250000 100000\n')
        membership = Path(self.directory.name) / 'membership'
        membership.write_text('0::/slice/task.service\n')
        self.assertEqual(fast_build.cgroup_cpus(root, membership), 3)
        (leaf / 'cpu.max').write_text('max 100000\n')
        self.assertEqual(fast_build.cgroup_cpus(root, membership), 6)
        (root / 'slice' / 'cpu.max').write_text('max 100000\n')
        self.assertIsNone(fast_build.cgroup_cpus(root, membership))
        self.assertIsNone(fast_build.cgroup_cpus(root, Path(self.directory.name) / 'missing'))

    def test_memory_limit_bounds_overlapping_heavy_programs(self):
        root = Path(self.directory.name) / 'cgroup'
        leaf = root / 'system.slice' / 'runner.service'
        leaf.mkdir(parents=True)
        (root / 'memory.max').write_text('max\n')
        (leaf / 'memory.max').write_text(f'{6 << 30}\n')
        membership = Path(self.directory.name) / 'membership'
        membership.write_text('0::/system.slice/runner.service\n')
        self.assertEqual(fast_build.cgroup_memory(root, membership), 6 << 30)
        (leaf / 'memory.max').write_text('max\n')
        self.assertIsNone(fast_build.cgroup_memory(root, membership))
        # The fast runner's 6 GiB fits one heavy program; no limit leaves the pool as is.
        self.assertEqual(fast_build.heavy_slots(3, 6 << 30), 1)
        self.assertEqual(fast_build.heavy_slots(3, 1 << 30), 1)
        self.assertEqual(fast_build.heavy_slots(3, 64 << 30), 3)
        with patch.object(fast_build, 'cgroup_memory', return_value=None):
            self.assertEqual(fast_build.heavy_slots(3), 3)
        self.assertTrue(fast_build.memory_heavy('pir-query-server', ['lib']))
        self.assertTrue(fast_build.memory_heavy('enhance-shared', ['lib']))
        self.assertFalse(fast_build.memory_heavy('pir-query-server', ['test']))
        self.assertFalse(fast_build.memory_heavy('status-shared', ['lib']))
        self.assertFalse(fast_build.memory_heavy('receiver-indexer', ['lib']))

    def test_pool_never_overlaps_more_heavy_programs_than_its_slots(self):
        import threading
        import time
        import unit_tests
        lock = threading.Lock()
        state = {'heavy': 0, 'peak': 0, 'running': 0, 'busiest': 0}
        order = []

        def invoke(program):
            with lock:
                order.append(program['name'])
                state['running'] += 1
                state['busiest'] = max(state['busiest'], state['running'])
                if program.get('heavy'):
                    state['heavy'] += 1
                    state['peak'] = max(state['peak'], state['heavy'])
            time.sleep(0.02)
            with lock:
                state['running'] -= 1
                state['heavy'] -= bool(program.get('heavy'))

        programs = [dict(name=f'heavy{i}', heavy=True) for i in range(3)]
        programs += [dict(name=f'light{i}') for i in range(4)]
        self.assertEqual(unit_tests.run_pool(programs, 3, 1, invoke), [])
        self.assertEqual(state['peak'], 1)
        self.assertEqual(state['busiest'], 3)
        self.assertCountEqual(order, [program['name'] for program in programs])
        # Light programs start while the heavy ones wait for the single slot.
        self.assertLess(order.index('light0'), order.index('heavy1'))

    def test_a_free_heavy_slot_goes_to_the_heavy_program_with_most_cases(self):
        import unit_tests
        order = []
        programs = [dict(name='short', heavy=True, case_count=3), dict(name='long', heavy=True, case_count=90),
                    dict(name='middle', heavy=True, case_count=40)]
        unit_tests.run_pool(programs, 1, 1, lambda program: order.append(program['name']))
        self.assertEqual(order, ['long', 'middle', 'short'])

    def test_enhance_runtime_starts_before_a_larger_query_host_partition(self):
        import unit_tests
        order = []
        programs = [dict(name='host', package='pir-query-server', heavy=True, case_count=98),
                    dict(name='enhance', package='enhance-shared', heavy=True, case_count=47),
                    dict(name='authority', package='pir-query-server', case_count=40),
                    dict(name='prepared', package='pir-query-server', heavy=True, case_count=8)]
        unit_tests.run_pool(programs, 1, 1, lambda program: order.append(program['name']))
        self.assertEqual(order, ['enhance', 'host', 'prepared', 'authority'])

    def test_a_free_heavy_slot_starts_before_earlier_light_programs(self):
        import unit_tests
        order = []
        programs = [dict(name='light', case_count=20),
                    dict(name='short', heavy=True, case_count=3),
                    dict(name='long', heavy=True, case_count=90)]
        unit_tests.run_pool(programs, 1, 1, lambda program: order.append(program['name']))
        self.assertEqual(order, ['long', 'short', 'light'])

    def test_hint_and_enhance_publication_lead_the_fast_pool(self):
        hint = ('pir-e2e-tests', 'ci_hint')
        with patch.object(fast_build, 'available_cpus', return_value=8):
            self.assertEqual(fast_build.pool_flags('enhance-publisher', ['lib'], ('enhance-publisher', '')),
                             (False, True))
            self.assertEqual(fast_build.pool_flags('pir-e2e-tests', ['test'], hint), (False, True))
            self.assertEqual(fast_build.pool_flags('transparent-publisher', ['lib'], ('transparent-publisher', '')),
                             (False, False))
            self.assertLess(
                fast_build.program_order(dict(package='enhance-publisher', integration=False,
                                              case_count=40, lead=True)),
                fast_build.program_order(dict(package='transparent-publisher', integration=False,
                                              case_count=30)))
            self.assertLess(
                fast_build.program_order(dict(package='receiver-indexer', integration=False,
                                              case_count=29)),
                fast_build.program_order(dict(package='pir-apm', integration=False,
                                              case_count=77)))
        with patch.object(fast_build, 'available_cpus', return_value=3):
            exclusive, lead = fast_build.pool_flags('enhance-publisher', ['lib'], ('enhance-publisher', ''))
            self.assertTrue(exclusive)
            self.assertFalse(lead)
            exclusive, lead = fast_build.pool_flags('pir-e2e-tests', ['test'], hint)
            self.assertTrue(exclusive)
            self.assertFalse(lead)
            self.assertTrue(fast_build.pool_flags('enhance-shared', ['lib'], ('enhance-shared', ''))[0])

    def test_pool_raises_the_first_error_unless_tolerated(self):
        import unit_tests

        def invoke(program):
            if program.get('fail'):
                raise ValueError('case failed')

        programs = [dict(name='a', fail=True), dict(name='b', heavy=True)]
        cancelled = []
        with self.assertRaisesRegex(ValueError, 'case failed'):
            unit_tests.run_pool(programs, 1, 1, invoke, cancel=lambda: cancelled.append(True))
        self.assertEqual(cancelled, [True])
        failures = unit_tests.run_pool(programs, 2, 1, invoke, tolerate=lambda error: True)
        self.assertEqual([str(error) for error in failures], ['case failed'])

    def test_status_unit_program_runs_alone_only_on_small_hosts(self):
        names = {'status::sync::tests::case', 'config::tests::case'}
        with patch.object(fast_build, 'available_cpus', return_value=3):
            self.assertTrue(fast_build.status_runs_alone('pir-query-server', ['lib'], names))
            self.assertFalse(fast_build.status_runs_alone(
                'pir-query-server', ['lib'], {'enhance::tests::case'}))
            self.assertFalse(fast_build.status_runs_alone('pir-query-server', ['test'], names))
            self.assertFalse(fast_build.status_runs_alone('receiver-indexer', ['lib'], names))
        with patch.object(fast_build, 'available_cpus', return_value=8):
            self.assertFalse(fast_build.status_runs_alone('pir-query-server', ['lib'], names))

    def test_rust_tests_wait_for_helpers_only_on_small_hosts(self):
        from concurrent.futures import Future
        import fast
        helpers = Future()
        with patch.object(fast_build, 'available_cpus', return_value=8):
            self.assertIsNone(fast.tests_wait_for(helpers))
        with patch.object(fast_build, 'available_cpus', return_value=3):
            self.assertIsNone(fast.tests_wait_for(None))
            waiter = fast.tests_wait_for(helpers)
            # A failed helper stage is reported by its own future; tests still run.
            helpers.set_exception(RuntimeError('helper failed'))
            waiter()

    def test_runtime_libraries_run_alone_only_on_small_hosts(self):
        with patch.object(fast_build, 'available_cpus', return_value=3):
            self.assertTrue(fast_build.runtime_runs_alone('enhance-shared', ['lib']))
            self.assertTrue(fast_build.runtime_runs_alone('receiver-indexer', ['lib']))
            self.assertFalse(fast_build.runtime_runs_alone('enhance-shared', ['test']))
            self.assertFalse(fast_build.runtime_runs_alone('transparent-shared', ['lib']))
        with patch.object(fast_build, 'available_cpus', return_value=8):
            self.assertFalse(fast_build.runtime_runs_alone('enhance-shared', ['lib']))

    def test_libs_without_unit_tests_are_omitted_from_the_fast_compile(self):
        self.packages[1]['targets'][0]['test'] = False
        self.artifacts = [artifact for artifact in self.artifacts
                          if not (artifact['package_id'] == 'b' and artifact['target']['kind'] == ['lib'])]
        self.execute()
        lib_build = [command for command, _ in self.calls if command[:2] == ['cargo', 'test'] and '--lib' in command][0]
        self.assertIn('a', lib_build)
        self.assertNotIn('b', lib_build)
        plan = self.plans[0]
        self.assertFalse(any(program['package'] == 'b' and not program['integration'] for program in plan))
        self.assertTrue(any(program['package'] == 'a' and not program['integration'] for program in plan))

    def test_bins_without_unit_tests_are_omitted_from_the_fast_compile(self):
        root = Path(self.directory.name) / 'sources'
        root.mkdir()
        empty = root / 'empty.rs'
        tested = root / 'client.rs'
        empty.write_text('fn main() {}\n')
        tested.write_text('fn main() {}\n#[test]\nfn keeps_the_binary() {}\n')
        for package in self.packages:
            for target in package['targets']:
                if target['kind'] == ['bin']:
                    target['src_path'] = str(tested)
        self.packages[0]['targets'].append(
            dict(name='empty', kind=['bin'], src_path=str(empty)))
        self.execute()
        build = next(command for command, _ in self.calls if command[:2] == ['cargo', 'test'])
        self.assertNotIn('--bins', build)
        names = [build[i + 1] for i, word in enumerate(build[:-1]) if word == '--bin']
        self.assertEqual(names, ['client'])
        self.assertNotIn('empty', build)

    def test_target_declares_tests_follows_modules_and_fails_open(self):
        root = Path(self.directory.name) / 'scan'
        root.mkdir()
        (root / 'empty.rs').write_text('fn main() {}\n')
        (root / 'direct.rs').write_text('#[test]\nfn keeps() {}\n')
        (root / 'async_bin.rs').write_text('#[tokio::test]\nasync fn keeps() {}\n')
        (root / 'parent.rs').write_text('mod child;\nfn main() {}\n')
        (root / 'child.rs').write_text('#[test]\nfn nested() {}\n')
        self.assertFalse(fast_build.target_declares_tests(dict(src_path=str(root / 'empty.rs'))))
        self.assertTrue(fast_build.target_declares_tests(dict(src_path=str(root / 'direct.rs'))))
        self.assertTrue(fast_build.target_declares_tests(dict(src_path=str(root / 'async_bin.rs'))))
        self.assertTrue(fast_build.target_declares_tests(dict(src_path=str(root / 'parent.rs'))))
        self.assertTrue(fast_build.target_declares_tests(dict()))
        self.assertTrue(fast_build.target_declares_tests(dict(src_path=str(root / 'missing.rs'))))

    def test_one_build_preserves_units_binaries_fast_targets_and_package_specific_exclusions(self):
        self.execute()
        builds = [command for command, _ in self.calls if command[:2] == ['cargo', 'test']]
        self.assertEqual(len(builds), 2)
        build, lib_build = builds
        self.assertNotIn('--lib', build)
        self.assertIn('--lib', lib_build)
        self.assertIn('--bins', build)
        self.assertIn('--offline', build)
        self.assertEqual(build[build.index('--features') + 1], 'a/cli,a/reqwest')
        self.assertEqual([build[i + 1] for i, word in enumerate(build[:-1]) if word == '--test'], ['smoke'])
        self.assertNotIn('campaign', build)
        plan = self.plans[0]
        self.assertEqual(len(plan), 5)
        for program in plan:
            self.assertTrue(program['directory'].endswith('/' + program['package']))
            self.assertEqual(program['version'], '1.0.0')
            self.assertFalse(program['exclusive'])
            self.assertEqual(program['integration'], program['executable'].endswith('smoke'))
            expected = ['--skip', 'slow'] if program['package'] == 'a' and not program['executable'].endswith('smoke') else []
            self.assertEqual(program['args'], expected)
        runner, options = self.calls[-1]
        self.assertEqual(runner[runner.index('--jobs') + 1], '2')
        self.assertIn('--heavy-slots', runner)
        self.assertFalse(program['heavy'])
        self.assertIn('--budget', runner)
        self.assertEqual(options['env']['WALLET_PIR_ENFORCE_BUDGET'], '1')
        self.assertNotIn('QUALIFY_PUBLICATIONS', options['env'])
        self.assertFalse(Path(options['env']['WALLET_PIR_TEST_RUNTIME_CACHE']).exists())
        self.assertEqual(Path(options['env']['WALLET_PIR_CASE_LOG']).name, 'cases.jsonl')


    def test_complete_correctness_keeps_native_features_and_the_outer_case_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            receipt = Path(directory) / 'cases.jsonl'
            self.execute(additional_features=['a/native-reinspiring'],
                         environment=dict(os.environ, CORRECTNESS_OWNER='outer'),
                         case_log=receipt, enforce_budget=False)
        build = next(command for command, _ in self.calls if command[:2] == ['cargo', 'test'])
        self.assertIn('a/native-reinspiring', build[build.index('--features') + 1].split(','))
        environment = self.calls[-1][1]['env']
        self.assertEqual(environment['CORRECTNESS_OWNER'], 'outer')
        self.assertEqual(environment['WALLET_PIR_CASE_LOG'], str(receipt))
        self.assertEqual(environment['WALLET_PIR_ENFORCE_BUDGET'], '0')
        self.assertTrue(all('campaign' not in command for command, _ in self.calls))

    def test_full_campaign_features_cannot_expand_ordinary_correctness(self):
        with self.assertRaisesRegex(ValueError, 'cannot enable qualification'):
            self.execute(additional_features=['a/qualification-tests'])
        self.assertEqual(self.calls, [])
        self.artifacts[0]['features'] = ['qualification-tests']
        with self.assertRaisesRegex(ValueError, 'leaked into ordinary'):
            self.execute()
        self.assertEqual(self.plans, [])


    def test_priming_builds_the_same_units_without_running_any_program(self):
        self.execute()
        baseline = [command for command, _ in self.calls if command[:2] == ['cargo', 'test']]
        self.calls.clear()
        self.execute(compile_only=True)
        primed = [command for command, _ in self.calls if command[:2] == ['cargo', 'test']]
        self.assertEqual(primed, baseline)
        self.assertEqual(len(self.calls), 1 + len(baseline))


    def test_missing_library_cli_or_integration_artifacts_fail_before_execution(self):
        original = self.artifacts
        for omitted in original:
            with self.subTest(omitted=omitted['executable']):
                self.artifacts = [artifact for artifact in original if artifact != omitted]
                with self.assertRaisesRegex(ValueError, 'executables mismatch'):
                    self.execute()
                self.assertEqual(self.plans, [])

    def test_a_campaign_artifact_cannot_become_a_fast_program(self):
        self.artifacts.append(dict(package_id='a', target=dict(name='campaign', kind=['test']),
                                   executable='/fixture/a-campaign'))
        self.listings['/fixture/a-campaign'] = {'campaign'}
        with self.assertRaisesRegex(ValueError, 'extra_integrations'):
            self.execute()
        self.assertEqual(self.plans, [])

    def test_disabled_and_ignored_only_fast_targets_cannot_pass(self):
        for names in [set(), {'ignored'}]:
            with self.subTest(names=names):
                self.listings['/fixture/a-smoke'] = names
                self.ignored['/fixture/a-smoke'] = names
                with self.assertRaisesRegex(ValueError, 'no enabled, unignored'):
                    self.execute()
                self.assertEqual(self.plans, [])

    def test_feature_gated_exclusions_are_rejected_after_a_test_rename(self):
        self.listings['/fixture/a-a'] = {'renamed'}
        self.listings['/fixture/a-client'] = set()
        with self.assertRaisesRegex(ValueError, 'stale slow-test classification'):
            self.execute()
        self.assertEqual(self.plans, [])

    def test_a_fast_name_cannot_silently_select_another_packages_campaign(self):
        self.registry['b'] = dict(fast=[], full=['smoke', 'campaign'])
        with self.assertRaisesRegex(ValueError, 'also select campaign'):
            self.execute()
        self.assertEqual(self.calls, [])

    def test_affected_subset_compiles_feature_roots_without_running_them(self):
        root = Path(self.directory.name) / 'anchor'
        root.mkdir()
        source = root / 'lib.rs'
        source.write_text('#[test]\nfn anchor_case() {}\n')
        package = dict(id='transparent-shared', name='transparent-shared', version='1.0.0',
                       manifest_path=str(root / 'Cargo.toml'),
                       targets=[dict(name='transparent_shared', kind=['lib'], src_path=str(source))])
        self.packages.append(package)
        self.artifacts.append(dict(package_id='transparent-shared',
                                   target=package['targets'][0],
                                   executable='/fixture/transparent-shared'))
        self.listings['/fixture/transparent-shared'] = {'anchor_case'}
        self.execute(selected=['a', 'b'])
        build = next(command for command, _ in self.calls if command[:2] == ['cargo', 'test'])
        self.assertIn('-p', build)
        self.assertIn('transparent-shared', build)
        planned = {program['package'] for program in self.plans[0]}
        self.assertIn('a', planned)
        self.assertNotIn('transparent-shared', planned)

    def _cargo_tests(self, selected, **options):
        recorded = []
        recorded_lock = threading.Lock()

        def run(command, **kwargs):
            with recorded_lock:
                recorded.append(command)
            return []

        with patch.object(fast_build, 'run', side_effect=run), \
                patch.dict(os.environ, CARGO_TARGET_DIR=str(Path(self.directory.name) / 'target')):
            fast_build.execute(selected, compile_only=True, **options)
        commands = [command for command in recorded if command[:2] == ['cargo', 'test']]

        def side(command):
            return ('recovery_follow' in command
                    or 'transparent-publisher/fixtures' in command
                    or 'ci_hint' in command
                    or any(name in command for name in (
                        'recovery-witness-publisher', 'recovery-witness-shared')))

        stable = [command for command in commands if not side(command)]
        fixtures = [command for command in commands if 'transparent-publisher/fixtures' in command]
        hint = [command for command in commands if 'ci_hint' in command]
        recovery = [command for command in commands if 'recovery_follow' in command or
                    any(name in command for name in (
                        'recovery-witness-publisher', 'recovery-witness-shared'))]
        return stable + fixtures + hint + recovery

    def _command_parts(self, build):
        def values(flag):
            return [build[index + 1] for index, word in enumerate(build[:-1]) if word == flag]
        features = build[build.index('--features') + 1].split(',') if '--features' in build else []
        return values('-p'), values('--bin'), values('--test'), features

    def test_enhance_subset_compiles_the_warm_dev_dependency_closure(self):
        builds = self._cargo_tests(['enhance-shared'])
        # Two harnesses. One rustc of Transparent plus Enhance and Status does
        # not fit in the fast runner. The hint command links only the query host
        # and the hint target; pinning the other roots' shared features keeps
        # those crates warm without relinking their test binaries.
        self.assertEqual(len(builds), 4)
        stable, stable_lib, fixtures, hint = builds
        self.assertEqual(self._command_parts(fixtures)[0], ['transparent-publisher'])
        self.assertIn('--lib', fixtures)
        self.assertEqual(self._command_parts(fixtures)[3], ['transparent-publisher/fixtures'])
        stable_packages, bins, stable_tests, stable_features = self._command_parts(stable)
        hint_packages, hint_bins, hint_tests, hint_features = self._command_parts(hint)
        # Hosts stay named on the stable command. Taking them off for an Enhance
        # diff and putting them back afterwards rebuilds the closure.
        self.assertEqual(stable_packages, sorted(fast_build.FAST_FEATURE_ROOTS))
        self.assertEqual(hint_packages, ['pir-e2e-tests', 'pir-query-server'])
        self.assertNotIn('--lib', stable)
        self.assertIn('--lib', stable_lib)
        # Hint keeps library tests on the same command as its targets. Splitting
        # them off rebuilds the wallet client.
        self.assertIn('--lib', hint)
        self.assertNotIn('--bins', stable)
        self.assertEqual(bins, [
            'enhance-pir-load-test',
            'hierarchical-filter-eval', 'pir-monitor', 'rate-query',
            'shard-verify', 'txid-quality-canary', 'txid-rate'])
        self.assertEqual(hint_bins, [])
        # History and detail stay on the stable command. The reader targets stay
        # on every compile so a smaller diff cannot drop testing-node.
        self.assertEqual(stable_features, sorted({
            *fast_build.TRANSPARENT_QUERY_ROLES,
            'pir-query-server/receiver',
            'zakura-server-chain/enhance',
            'zakura-server-chain/testing-node',
            'zakura-server-chain/transparent',
        }))
        self.assertFalse(set(stable_features) & set(fast_build.PRODUCT_HOST_FEATURES.values()))
        self.assertEqual(hint_features, sorted({
            'pir-query-server/receiver',
            'pir-e2e-tests/enhance-fast',
            *fast_build.HINT_HOST_ROLES,
            'zakura-server-chain/enhance',
            'zakura-server-chain/testing-node',
            'zakura-server-chain/transparent',
            *fast_build.HINT_GRAPH_PINS,
        }))
        self.assertTrue(set(fast_build.TRANSPARENT_QUERY_ROLES).isdisjoint(hint_features))
        # status-publisher stays in the stable closure, so its fast object-access
        # HTTP target is compiled for every subset. Host tests stay there too.
        self.assertEqual(stable_tests, [
            'budgets', 'ci_smoke', 'commands', 'enhance', 'immutable_objects', 'lifecycle',
            'object_access_http', 'operator', 'receiver_ci_smoke', 'transparent'])
        self.assertEqual(hint_tests, ['ci_hint', 'operator'])
        transparent = self._cargo_tests(['transparent-publisher'])
        self.assertEqual(transparent[:2], [stable, stable_lib])
        self.assertEqual(self._command_parts(transparent[2])[3], ['transparent-publisher/fixtures'])
        # A status-only diff and a reader diff must name the same roots and
        # features. Dropping the reader on the smaller diff rebuilds the closure.
        status = self._cargo_tests(['status-publisher'])
        reader = self._cargo_tests(['zakura-server-chain', 'pir-node-rpc', 'pir-pipeline'])
        self.assertEqual(status, reader)
        self.assertEqual(status[:2], [stable, stable_lib])
        self.assertEqual(len(status), 3)
        self.assertEqual(self._command_parts(status[2])[3], ['transparent-publisher/fixtures'])

    def test_each_product_compiles_only_its_own_host_features(self):
        # History and detail reach the query host through the stable command.
        # Enabling them on pir-publisher links that library again. Fixture
        # tests compile on their own publisher command. The host dev-dependency
        # does not force those roles, so the Enhance command can leave them off.
        builds = self._cargo_tests(['transparent-publisher'])
        self.assertEqual(len(builds), 3)
        self.assertEqual(self._command_parts(builds[2])[3], ['transparent-publisher/fixtures'])
        packages, _bins, tests, features = self._command_parts(builds[0])
        self.assertIn('pir-publisher', packages)
        self.assertIn('pir-query-server', packages)
        self.assertIn('zakura-server-chain', packages)
        self.assertIn('ci_smoke', tests)
        self.assertNotIn('ci_hint', tests)
        self.assertEqual(features, sorted({
            *fast_build.TRANSPARENT_QUERY_ROLES,
            'pir-query-server/receiver',
            'zakura-server-chain/enhance',
            'zakura-server-chain/testing-node',
            'zakura-server-chain/transparent',
        }))
        self.assertNotIn('pir-e2e-tests/transparent-tests', features)
        self.assertNotIn('pir-publisher/transparent-history', features)
        self.assertNotIn('transparent-tools/query-host', features)
        self.assertIn('commands', tests)
        publisher = tomllib.loads(
            (ROOT / 'src/transparent/transparent-publisher/Cargo.toml').read_text())
        query = tomllib.loads((ROOT / 'src/pir-query-server/Cargo.toml').read_text())
        self.assertNotIn('pir-query-server', publisher.get('dev-dependencies', {}))
        # Fast compiles publisher fixtures on their own command. Qualification
        # enables that same fixture set and then the larger campaigns.
        self.assertTrue(publisher['dependencies']['pir-query-server']['optional'])
        self.assertEqual(publisher['features']['qualification-tests'],
                         ['fixtures', 'pir-query-server/test-support'])
        self.assertIn('dep:pir-query-server', publisher['features']['fixtures'])
        support = query['dev-dependencies']['query-test-support']
        self.assertEqual(support['package'], 'pir-query-server')
        self.assertEqual(support['features'], ['test-support'])
        self.assertIn('operator', tests)
        status_builds = self._cargo_tests(['status-publisher'])
        self.assertEqual(len(status_builds), 3)
        _packages, _bins, tests, features = self._command_parts(status_builds[0])
        self.assertNotIn('pir-publisher/status-tests', features)
        self.assertNotIn('ci_hint', tests)
        builds = self._cargo_tests(['enhance-shared', 'transparent-publisher'])
        self.assertEqual(self._command_parts(builds[0])[3], sorted({
            *fast_build.TRANSPARENT_QUERY_ROLES,
            'pir-query-server/receiver',
            'zakura-server-chain/enhance',
            'zakura-server-chain/testing-node',
            'zakura-server-chain/transparent',
        }))
        self.assertEqual(len(builds), 4)
        _packages, _bins, tests, features = self._command_parts(builds[3])
        self.assertEqual(tests, ['ci_hint', 'operator'])
        self.assertEqual(features, sorted({
            'pir-e2e-tests/enhance-fast', *fast_build.HINT_HOST_ROLES,
            *fast_build.HINT_GRAPH_PINS,
            *(set(self._command_parts(builds[0])[3]) - set(fast_build.TRANSPARENT_QUERY_ROLES)),
        }))
        self.assertTrue(set(fast_build.TRANSPARENT_QUERY_ROLES).isdisjoint(features))
        self.assertEqual(self._command_parts(builds[3])[0], ['pir-e2e-tests', 'pir-query-server'])
        self.assertIn('--lib', builds[3])

    def test_recovery_node_fixture_is_compiled_separately(self):
        builds = self._cargo_tests(['pir-e2e-tests'], products={'recovery-witness'})
        selected = [self._command_parts(build)[2:] for build in builds
                    if 'recovery_follow' in build]
        self.assertEqual(selected, [(['recovery_follow'], ['pir-e2e-tests/recovery-witness'])])
        stable_packages = self._command_parts(builds[0])[0]
        self.assertEqual(stable_packages, sorted(fast_build.FAST_FEATURE_ROOTS))
        self.assertNotIn('recovery-witness-publisher', stable_packages)
        self.assertNotIn('recovery-witness-shared', stable_packages)
        recovery = [build for build in builds if 'recovery_follow' in build]
        self.assertEqual(recovery[0][recovery[0].index('--jobs') + 1], '2')

    def test_recovery_packages_stay_off_the_stable_command(self):
        builds = self._cargo_tests(['recovery-witness-publisher', 'recovery-witness-shared'])
        stable_packages = self._command_parts(builds[0])[0]
        self.assertEqual(stable_packages, sorted(fast_build.FAST_FEATURE_ROOTS))
        recovery = [build for build in builds if 'recovery_follow' in build]
        self.assertEqual(len(recovery), 1)
        packages, _bins, tests, features = self._command_parts(recovery[0])
        self.assertEqual(packages, ['pir-e2e-tests', 'recovery-witness-publisher',
                                    'recovery-witness-shared'])
        self.assertIn('--lib', recovery[0])
        self.assertEqual(tests, ['recovery_follow'])
        self.assertEqual(features, ['pir-e2e-tests/recovery-witness'])
        self.assertEqual(recovery[0][recovery[0].index('--jobs') + 1], '2')

    def test_a_shared_diff_keeps_the_warm_recovery_command(self):
        # Reverse dependencies can select one recovery package without making
        # the diff a recovery-witness product. The side compile must still
        # match the warm recovery command, or Cargo rebuilds third-party crates.
        builds = self._cargo_tests(
            ['pir-e2e-tests', 'recovery-witness-publisher', 'zakura-server-chain'],
            products=frozenset())
        recovery = [build for build in builds if 'recovery-witness-publisher' in build]
        self.assertEqual(len(recovery), 1)
        packages, _bins, tests, features = self._command_parts(recovery[0])
        self.assertEqual(packages, ['pir-e2e-tests', 'recovery-witness-publisher',
                                    'recovery-witness-shared'])
        self.assertIn('--lib', recovery[0])
        self.assertEqual(tests, ['recovery_follow'])
        self.assertEqual(features, ['pir-e2e-tests/recovery-witness'])
        self.assertNotIn('ci_hint', [test for build in builds
                                     for test in self._command_parts(build)[2]])

    def test_a_shared_diff_leaves_host_product_features_off(self):
        # Dependents of a shared crate are selected, but the diff itself is not a product.
        builds = self._cargo_tests(
            ['enhance-shared', 'pir-publisher', 'pir-e2e-tests', 'transparent-publisher'],
            products=frozenset())
        features, tests = [], []
        for build in builds:
            _packages, _bins, build_tests, build_features = self._command_parts(build)
            features.extend(build_features)
            tests.extend(build_tests)
        self.assertFalse(set(features) & set(fast_build.PRODUCT_HOST_FEATURES.values()))
        self.assertNotIn('pir-e2e-tests/transparent-tests', features)
        self.assertNotIn('pir-e2e-tests/enhance-tests', features)
        self.assertNotIn('pir-publisher/status-tests', features)
        self.assertNotIn('ci_hint', tests)

    def test_hardware_features_cannot_silently_replace_reference_arithmetic(self):
        self.packages[0]['targets'][1]['required-features'] = ['native-reinspiring']
        with self.assertRaisesRegex(ValueError, 'reference arithmetic separate'):
            self.execute()
        self.assertEqual(self.calls, [])

    def test_a_lockfile_change_reseeds_the_side_target_from_stable(self):
        root = Path(self.directory.name)
        stable = root / 'target'
        fingerprints = stable / 'release-fast' / '.fingerprint'
        fingerprints.mkdir(parents=True)
        (fingerprints / 'unit').write_text('stable')
        side = root / 'target-recovery-witness'
        side_prints = side / 'release-fast' / '.fingerprint'
        side_prints.mkdir(parents=True)
        (side_prints / 'unit').write_text('stale-side')
        hint = root / 'target-hint'
        hint.mkdir()
        env = {'CARGO_TARGET_DIR': str(stable)}
        self.assertEqual(fast_build.hint_target_dir(env), hint)
        self.assertFalse(fast_build.side_lock_stale(env))
        fast_build.write_side_lock_stamp(env)
        self.assertFalse(fast_build.side_lock_stale(env))
        (side / fast_build.LOCK_STAMP).write_text('0' * 64 + '\n')
        self.assertTrue(fast_build.side_lock_stale(env))
        fast_build.write_side_lock_stamp(env)
        (hint / fast_build.LOCK_STAMP).write_text('0' * 64 + '\n')
        self.assertTrue(fast_build.side_lock_stale(env))
        snapshot = root / 'target-stable-snapshot'
        fast_build.snapshot_target(stable, snapshot)
        (fingerprints / 'unit').write_text('side-rebuild')
        fast_build.snapshot_target(stable, side)
        relocated = fast_build.relocate_executables(
            [{'executable': str(stable / 'release-fast' / 'deps' / 'case')}],
            stable, side)
        self.assertEqual(relocated[0]['executable'],
                         str(side / 'release-fast' / 'deps' / 'case'))
        self.assertEqual((side / 'release-fast' / '.fingerprint' / 'unit').read_text(),
                         'side-rebuild')
        fast_build.snapshot_target(snapshot, stable)
        self.assertEqual((fingerprints / 'unit').read_text(), 'stable')

    def test_a_lockfile_change_compiles_side_commands_on_the_reseeded_targets(self):
        recorded = []
        recorded_lock = threading.Lock()
        target = Path(self.directory.name) / 'target'
        fingerprints = target / 'release-fast' / '.fingerprint'
        fingerprints.mkdir(parents=True)
        (fingerprints / 'unit').write_text('rebuilt-stable')

        def run(command, **kwargs):
            with recorded_lock:
                recorded.append((command, dict(kwargs.get('env') or {})))
            return []

        with patch.object(fast_build, 'run', side_effect=run), \
                patch.object(fast_build, 'side_lock_stale', return_value=True), \
                patch.dict(os.environ, CARGO_TARGET_DIR=str(target)):
            fast_build.execute(
                ['pir-e2e-tests', 'pir-query-server', 'transparent-publisher',
                 'recovery-witness-publisher', 'recovery-witness-shared'],
                offline=True, compile_only=True,
                products={'enhance', 'transparent', 'recovery-witness'})
        cargo = [(command, env) for command, env in recorded if command[:2] == ['cargo', 'test']]
        self.assertTrue(cargo)
        stable = str(target)
        recovery = str(target.parent / 'target-recovery-witness')
        hint = str(target.parent / 'target-hint')
        side_dirs = set()
        for command, env in cargo:
            directory = env.get('CARGO_TARGET_DIR')
            if ('recovery_follow' in command
                    or 'transparent-publisher/fixtures' in command
                    or any(name in command for name in (
                        'recovery-witness-publisher', 'recovery-witness-shared'))):
                self.assertEqual(directory, recovery)
                side_dirs.add(directory)
            elif 'ci_hint' in command:
                self.assertEqual(directory, hint)
                side_dirs.add(directory)
            else:
                self.assertEqual(directory, stable)
        self.assertEqual(side_dirs, {recovery, hint})
        self.assertEqual((fingerprints / 'unit').read_text(), 'rebuilt-stable')
        self.assertEqual(
            (Path(recovery) / 'release-fast' / '.fingerprint' / 'unit').read_text(),
            'rebuilt-stable')
        self.assertEqual(
            (Path(hint) / 'release-fast' / '.fingerprint' / 'unit').read_text(),
            'rebuilt-stable')

    def test_moved_operator_tests_spawn_the_query_server_from_their_own_target(self):
        root = Path(self.directory.name)
        stable, hint = root / 'target', root / 'target-hint'
        compiled = str(stable / 'release-fast' / 'deps' / 'operator-1')
        moved = fast_build.relocate_executables([{'executable': compiled}], stable, hint)[0]['executable']
        for executable, target in ((compiled, stable), (moved, hint)):
            self.assertEqual(fast_build.query_server_bin_env('pir-query-server', 'operator', executable),
                             {'WALLET_PIR_QUERY_SERVER_BIN': str(target / 'release-fast' / 'pir-query-server')})
        self.assertIsNone(fast_build.query_server_bin_env('pir-query-server', 'ci_smoke', compiled))

    def test_program_env_reaches_the_spawned_test(self):
        import unit_tests
        marker = str(Path(self.directory.name) / 'preserved-host')
        program = dict(
            executable=sys.executable, directory=str(ROOT), package='pir-query-server',
            version='0', integration=False,
            args=['-c',
                  'import os,sys; sys.exit(0 if os.environ.get("WALLET_PIR_QUERY_SERVER_BIN")==sys.argv[1] else 1)',
                  marker],
            env={'WALLET_PIR_QUERY_SERVER_BIN': marker})
        with redirect_stdout(io.StringIO()):
            unit_tests.execute([program], 1)


class DiffProductTests(unittest.TestCase):
    def test_a_diff_enables_only_the_products_it_touches(self):
        from fast import diff_products, workspace_packages
        packages = workspace_packages()
        self.assertEqual(diff_products(packages, ['src/enhance/enhance-publisher/src/lib.rs']),
                         frozenset({'enhance'}))
        self.assertEqual(diff_products(packages, ['src/status/status-publisher/src/lib.rs']),
                         frozenset({'status'}))
        self.assertEqual(diff_products(packages, ['src/transparent/transparent-publisher/src/lib.rs']),
                         frozenset({'transparent'}))
        self.assertEqual(diff_products(packages, [
            'src/enhance/enhance-publisher/src/lib.rs',
            'src/transparent/transparent-publisher/src/lib.rs']),
            frozenset({'enhance', 'transparent'}))
        self.assertEqual(diff_products(packages, ['src/shared/pir-pipeline/src/lib.rs']), frozenset())
        self.assertEqual(diff_products(packages, ['src/pir-publisher/src/lib.rs']), frozenset())
        self.assertEqual(diff_products(packages, ['src/pir-publisher/tests/lifecycle.rs']), frozenset())
        self.assertEqual(diff_products(packages, ['src/pir-query-server/src/lib.rs']), frozenset())
        self.assertEqual(diff_products(packages, ['src/pir-query-server/Cargo.toml']), frozenset())
        self.assertEqual(diff_products(packages, ['src/transparent/transparent-publisher/Cargo.toml']),
                         frozenset({'transparent'}))
        self.assertEqual(diff_products(packages, ['crates/deleted/Cargo.toml']),
                         frozenset({'enhance', 'status', 'transparent', 'recovery-witness'}))
        self.assertEqual(diff_products(packages, ['tools/pir-e2e-tests/tests/ci_hint.rs']),
                         frozenset({'enhance'}))
        self.assertEqual(diff_products(packages, ['tools/pir-e2e-tests/tests/shard_filters.rs']),
                         frozenset({'transparent'}))
        self.assertEqual(diff_products(packages, ['tools/pir-e2e-tests/tests/support/mod.rs']),
                         frozenset({'enhance', 'transparent', 'recovery-witness'}))
        self.assertEqual(diff_products(packages, ['src/pir-query-server/src/recovery_witness/sync.rs']),
                         frozenset({'recovery-witness'}))
        self.assertEqual(diff_products(packages, ['tools/ci/fast_build.py']), frozenset())
        self.assertEqual(diff_products(packages, ['Cargo.toml']),
                         frozenset({'enhance', 'status', 'transparent', 'recovery-witness'}))
        self.assertEqual(diff_products(packages, ['src/receiver/receiver-store/src/lib.rs']), frozenset())


if __name__ == '__main__':
    unittest.main()


class PublisherCampaignTierTests(unittest.TestCase):
    def test_repeated_fault_campaigns_keep_full_coverage_and_fast_representatives(self):
        import json
        from pathlib import Path
        root = Path(__file__).resolve().parents[2]
        # Former fault campaigns remain ordinary executable cases; their input
        # size changes under the explicit full-qualification feature instead.
        self.assertEqual(json.loads((root / 'tools/ci/slow-tests.json').read_text()), {})
        import sys
        sys.path.insert(0, str(root / 'tools/ci'))
        from full_packages import commands, inventory
        full = commands('transparent', inventory())
        self.assertFalse(any('--skip' in command for command in full))
        self.assertIn('transparent-publisher', full[-1])
        features = full[-1][full[-1].index('--features') + 1].split(',')
        self.assertIn('transparent-publisher/qualification-tests', features)
        self.assertIn('transparent-shared/qualification-tests', features)
