#!/usr/bin/env python3
"""Dashboard + real autumn-op + etcd/manager/EN/PS, with owned process cleanup.

Build first: cargo build -p autumn-server --bins
Run: bash crates/server/src/bin/autumn_dashboard/tests/api_contract.sh
Uses Cargo's target directory; AUTUMN_BIN_DIR can select another build.
"""
import json
import os
from pathlib import Path
import random
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[6]
BIN = Path(os.environ.get('AUTUMN_BIN_DIR') or (Path(json.loads(subprocess.check_output(
    ['cargo', 'metadata', '--format-version', '1', '--no-deps', '--locked', '--offline'], cwd=ROOT))['target_directory']) / 'debug'))
PAGE = Path(__file__).resolve().parents[1] / 'static/index.html'


def ports():
    for _ in range(100):
        base = random.randrange(22000, 50000)
        sockets = []
        try:
            for offset in (1, 101, 1101, 201, 301, 401, 402, 601, 701):
                s = socket.socket()
                sockets.append(s)
                s.bind(('127.0.0.1', base + offset))
            return base
        except OSError:
            pass
        finally:
            for s in sockets:
                s.close()
    raise RuntimeError('no free test port band')


def eventually(fn, timeout=30):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except (AssertionError, OSError, subprocess.SubprocessError, ValueError) as exc:
            last = exc
        time.sleep(.2)
    raise AssertionError(f'condition did not settle: {last}')


def run():
    base = ports()
    mgr, en, ps, dash, etcd = [base + n for n in (1, 101, 201, 301, 401)]
    # A PS or EN serves /metrics on its service port + 500 unless told otherwise.
    en_metrics, ps_metrics = en + 500, ps + 500
    address = f'127.0.0.1:{mgr}'
    children, logs = [], []
    with tempfile.TemporaryDirectory(prefix='autumn-dashboard-') as tmp:
        work = Path(tmp)
        secret = work / 'cluster.secret'
        secret.write_text('dashboard-test-cluster-secret-0123456789abcdef\n')
        def spawn(name, args):
            log = open(work / (name + '.log'), 'wb')
            logs.append(log)
            child = subprocess.Popen(args, stdout=log, stderr=log)
            children.append(child)
            return child
        def op(*args):
            result = subprocess.run([str(BIN / 'autumn-op'), '--manager', address,
                '--cluster-secret-file', str(secret), '--json', *map(str, args)],
                capture_output=True, text=True, timeout=15)
            if result.returncode:
                raise RuntimeError(result.stdout + result.stderr)
            return json.loads(result.stdout) if result.stdout.strip().startswith(('{', '[')) else result.stdout
        def http(route, body=None, expected=200):
            request = urllib.request.Request(f'http://127.0.0.1:{dash}{route}',
                data=None if body is None else json.dumps(body).encode(),
                headers={'Content-Type': 'application/json'})
            try:
                response = urllib.request.urlopen(request, timeout=40)
            except urllib.error.HTTPError as exc:
                response = exc
            with response:
                raw = response.read()
                assert response.status == expected, (route, response.status, raw)
            return raw if route == '/' else json.loads(raw)
        def ready(port):
            with socket.create_connection(('127.0.0.1', port), timeout=.2):
                return True
        try:
            spawn('etcd', ['etcd', '--name', 'dashboard-test', '--data-dir', str(work/'etcd'),
                '--listen-client-urls', f'http://127.0.0.1:{etcd}', '--advertise-client-urls', f'http://127.0.0.1:{etcd}',
                '--listen-peer-urls', f'http://127.0.0.1:{etcd+1}', '--initial-advertise-peer-urls', f'http://127.0.0.1:{etcd+1}',
                '--initial-cluster', f'dashboard-test=http://127.0.0.1:{etcd+1}'])
            eventually(lambda: ready(etcd))
            manager = spawn('manager', [str(BIN/'autumn-manager-server'), '--port', str(mgr), '--listen', '127.0.0.1',
                '--cluster-secret-file', str(secret), '--manager-id', '1', '--etcd', f'127.0.0.1:{etcd}'])
            eventually(lambda: ready(mgr))
            # Read-only status proves that leader election/replay finished.
            def leader():
                try:
                    return op('auto-policy', 'status')
                except RuntimeError:
                    return False
            eventually(leader)
            for d in ('en/d0', 'en/d1'):
                (work/d).mkdir(parents=True)
            op('format', work/'en/d0', work/'en/d1')
            cpu = str(min(os.sched_getaffinity(0))) if hasattr(os, 'sched_getaffinity') else '0'
            spawn('en', [str(BIN/'autumn-extent-node'), '--data', f'{work}/en/d0,{work}/en/d1', '--port', str(en),
                '--manager', address, '--cpuset', cpu, '--advertise', f'127.0.0.1:{en}', '--listen', '127.0.0.1',
                '--cluster-secret-file', str(secret)])
            eventually(lambda: ready(en))
            def disks_ready():
                v = op('overview')
                return v.get('nodes') and len(v['nodes'][0].get('disks', [])) == 2 and all(d['reported'] for d in v['nodes'][0]['disks'])
            eventually(disks_ready)
            op('bootstrap', '--replication', '1+0')
            spawn('ps', [str(BIN/'autumn-ps'), '--psid', '1', '--port', str(ps), '--manager', address,
                '--listen', '127.0.0.1', '--advertise', f'127.0.0.1:{ps}', '--cluster-secret-file', str(secret)])
            eventually(lambda: ready(ps))
            spawn('dashboard', [str(BIN/'autumn-dashboard'), '--manager', address, '--autumn-op', str(BIN/'autumn-op'),
                '--port', str(dash), '--listen', '127.0.0.1', '--cluster-secret-file', str(secret),
                '--metrics-interval-secs', '1'])
            eventually(lambda: ready(dash))
            assert http('/') == PAGE.read_bytes(), 'served page must be from this build'
            # Another site's page in the operator's browser: a form post needs no
            # preflight, and a name resolving to the dashboard (DNS rebinding)
            # sends that name as Host. Neither may reach autumn-op.
            def refused(route, headers, body=None):
                request = urllib.request.Request(f'http://127.0.0.1:{dash}{route}',
                    data=body, headers=headers)
                try:
                    urllib.request.urlopen(request, timeout=10).close()
                    raise AssertionError((route, headers, 'served'))
                except urllib.error.HTTPError as exc:
                    assert exc.code == 403, (route, headers, exc.code)
            refused('/api/action', {'Content-Type': 'text/plain', 'Origin': 'http://evil.example'}, b'{"action":"rebalance"}')
            refused('/api/action', {'Content-Type': 'application/json', 'Host': 'evil.example'}, b'{"action":"rebalance"}')
            refused('/api/overview', {'Host': 'evil.example'})
            def overview_ready():
                v = http('/api/overview')
                return v if v.get('ps_servers') and v.get('partitions') and v['ps_servers'][0]['partition_count'] > 0 else None
            v = eventually(overview_ready)
            assert not v.get('errors'), v.get('errors')
            capacity = v['df']
            logical = capacity['logical_stored_sealed'] + capacity['logical_open_tail']
            assert capacity['logical_size'] == logical
            expected_amp = capacity['raw_used'] / logical if logical else 0
            assert abs(capacity['amplification'] - expected_amp) < 1e-12
            health = v['extent_health']
            assert health is not None, 'the leader answers the extent health summary'
            assert 'status' not in health and health['unavailable'] == 0 and health['degraded'] == 0, health
            status = v['status']
            assert status is not None, 'the leader answers the cluster status'
            assert status['managers']['leader'] == 1 and status['managers']['expected'] == 1, status['managers']
            assert status['partition_servers']['expected'] == 1 and status['extent_nodes']['expected'] >= 1, status
            assert {'sampled_at_ms','extents','recovery_inflight'} <= status.keys()
            assert {'sealed_extents','open_extents','clean','no_redundancy','recovering','degraded_bytes','slots_not_serving','problems'} <= health.keys()
            server = v['ps_servers'][0]
            assert {'ps_id','addr','last_heartbeat_secs_ago','partition_count','n','size','req_per_sec','write_bytes_per_sec','read_bytes_per_sec','total_extents','open_count','ready'} <= server.keys()
            assert server['last_heartbeat_secs_ago'] is not None and server['last_heartbeat_secs_ago'] < 60
            # The PS reports its /metrics address on its heartbeat; the
            # dashboard scrapes it and serves the history.
            eventually(lambda: http('/api/overview')['ps_servers'][0].get('metrics_addr') == f'127.0.0.1:{ps_metrics}')
            def scrape(port, path='/metrics'):
                with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}', timeout=5) as r:
                    return r.read().decode()
            text = scrape(ps_metrics)
            for name in ('autumn_ps_partitions', 'autumn_ps_block_cache_hits_total', 'autumn_ps_block_cache_capacity_bytes',
                         'autumn_ps_sst_tables', 'autumn_ps_partition_sst_tables_max', 'autumn_ps_memtable_bytes',
                         'autumn_ps_flushes_total', 'autumn_ps_minor_compactions_total',
                         'autumn_ps_compaction_write_bytes_total', 'autumn_ps_get_sst_checks_total',
                         'autumn_ps_vp_reads_total', 'autumn_ps_write_bytes_total', 'autumn_ps_get_duration_seconds'):
                assert f'# TYPE {name} ' in text, name
            assert 'part=' not in text and 'ps=' not in text, 'PS series carry no partition or ps label'
            assert '# TYPE autumn_en_append_bytes_total ' in scrape(en_metrics)
            # autumn-op lists both for Prometheus, once the EN's df answer carried its address.
            def file_sd():
                groups = op('info', '--file-sd')
                return groups if len(groups) == 2 else None
            assert eventually(file_sd) == [
                {'targets': [f'127.0.0.1:{ps_metrics}'], 'labels': {'autumn_role': 'ps', 'ps_id': '1'}},
                {'targets': [f'127.0.0.1:{en_metrics}'], 'labels': {'autumn_role': 'en', 'node_id': str(v['nodes'][0]['node_id'])}},
            ]
            def history():
                m = http('/api/metrics')
                return m if len(m['t']) >= 3 and m['series'].get('block_cache_capacity_bytes', [None])[-1] else None
            m = eventually(history)
            assert m['ps'] == [{'ps_id': 1, 'metrics_addr': f'127.0.0.1:{ps_metrics}', 'last_ok_ms': m['ps'][0]['last_ok_ms'], 'error': None}], m['ps']
            assert m['series']['block_cache_capacity_bytes'][-1] == 512 * 1024 * 1024
            assert len(m['series']['sst_tables']) == len(m['t'])
            ps_view = http('/api/metrics?scope=ps&id=1')
            assert ps_view['series']['block_cache_capacity_bytes'][-1] == 512 * 1024 * 1024
            http(f"/api/metrics?scope=part&id={v['partitions'][0]['part_id']}", expected=400)
            http('/api/metrics?scope=ps', expected=400)
            disks = v['nodes'][0]['disks']
            assert len(disks) == 2 and len({d['disk_id'] for d in disks}) == 2
            assert all(d['reported'] and d['online'] and not d['faulted'] and d['total'] > 0 and d['uuid'] for d in disks)
            pid = v['partitions'][0]['part_id']
            detail = http(f'/api/partition/{pid}')
            assert detail['has_overlap'] == 0 and isinstance(detail['extents'], list)
            assert http('/api/action', {'action':'compact','part_id':pid})['ok']
            def history_ready():
                ops = http('/api/ops')
                assert ops['history_error'] is None
                return ops if ops['history'] else None
            ops = eventually(history_ready)
            assert isinstance(ops['live'], list)
            assert {'op_id','kind','state','progress_done','progress_total','started_at','finished_at'} <= ops['history'][0].keys()
            # All switches off: safely exercise Armed without actuating maintenance.
            name = 'contract-\'"&policy'
            switches = {k:False for k in ('split','ec','compact','gc','merge','rebalance','repair','scrub')}
            for route, body in [('/api/policies/activate', {}), ('/api/policies/activate', {'enabled':'false'}),
                ('/api/policies/activate', {'active':'--arm'}), ('/api/policies/delete', {'name':'--arm'}),
                ('/api/policies/upsert', {'name':'bad','switches':switches,'max_actions':2**32}),
                ('/api/policies/upsert', {'name':'bad','switches':{'gc':'yes'}}),
                ('/api/policies/upsert', {'name':'bad','switches':{'typo':True}})]:
                http(route, body, expected=400)
            config = {'name':name,'switches':switches,'interval':2,'cooldown':0,'max_actions':1}
            assert http('/api/policies/upsert', config)['ok']
            # A description is free text, and it reaches autumn-op's command
            # line. One spelled like a global flag must be STORED, not eaten:
            # before `op_argv` put `--` before the command, this set the
            # global --manager (last wins) and an unauthenticated caller
            # pointed a cluster-secret-bearing autumn-op wherever it liked.
            # The real binary, so an autumn-op that does not know the marker
            # fails here too.
            armed = '--manager=127.0.0.1:1'
            assert http('/api/policies/upsert', {**config,'desc':armed})['ok']
            assert next(p for p in http('/api/policies')['policies'] if p['name']==name)['desc'] == armed
            initial = http('/api/policies')
            assert initial['mode'] == 'off' and not initial['active']
            # Start selects and runs in one HTTP request.
            assert http('/api/policies/activate', {'active':name})['ok']
            state = http('/api/policies')
            assert (state['mode'], state['active']) == ('armed', name)
            assert next(p for p in state['policies'] if p['name']==name)['switches'] == switches
            assert http('/api/policies/activate', {'enabled':False})['ok']
            assert http('/api/policies')['mode'] == 'off'
            # Bare enable restarts the policy still selected.
            assert http('/api/policies/activate', {'enabled':True})['ok']
            assert http('/api/policies')['mode'] == 'armed'
            assert http('/api/policies/activate', {'enabled':False})['ok']
            assert http('/api/policies')['mode'] == 'off'
            assert http('/api/policies/delete', {'name':name})['ok']
            assert all(p['name'] != name for p in http('/api/policies')['policies'])
            failure = http('/api/policies/upsert', {**config,'name':'balanced'}, expected=502)
            assert failure['ok'] is False and 'built-in' in failure['output']
            # Unreachable manager must remain a gateway failure, including bare Arm.
            manager.terminate(); manager.wait(timeout=10)
            http('/api/policies', expected=502)
            http('/api/policies/activate', {'enabled':True}, expected=502)
            print('dashboard API contract OK: page, topology, PS metrics history, disks, detail, durable ops, policy lifecycle, validation, upstream failures')
        except BaseException:
            for log in logs:
                log.flush()
            for log in work.glob('*.log'):
                print(f'--- {log.name} ---\n' + log.read_text(errors='replace')[-5000:])
            raise
        finally:
            for child in reversed(children):
                if child.poll() is None:
                    child.terminate()
            for child in children:
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill(); child.wait()
            for log in logs:
                log.close()


if __name__ == '__main__':
    run()
