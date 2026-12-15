import argparse
import concurrent.futures as cf
import collections
import threading
import time
import uuid
import math
import requests
from requests.adapters import HTTPAdapter

URLS = [f'http://localhost:{p}' for p in (5001, 5002, 5003)]
local = threading.local()

def session():
    if not hasattr(local, 'session'):
        local.session = requests.Session()
        local.session.mount('http://', HTTPAdapter(max_retries=0))
    return local.session

def leader():
    for url in URLS:
        try:
            r = session().get(url + '/status', timeout=2)
            r.raise_for_status()
            if str(r.json().get('role', '')).lower() == 'leader':
                return url
        except (requests.RequestException, ValueError):
            pass
    raise RuntimeError('No leader found')

def percentile(values, p):
    if not values:
        return float('nan')
    return sorted(values)[max(0, math.ceil(len(values)*p/100)-1)]

def snapshot(url):
    r = session().get(url + '/debug/log', timeout=15)
    r.raise_for_status()
    d = r.json()
    return d['commitIndex'], d['entries']

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('count', type=int)
    parser.add_argument('workers', type=int)
    parser.add_argument('--timeout', type=float, default=10)
    args = parser.parse_args()
    if min(args.count, args.workers, args.timeout) <= 0:
        parser.error('Arguments must be positive')
    url = leader()
    prefix = 'load_' + uuid.uuid4().hex[:12] + '_'
    print(f'Leader: {url}\nWrites: {args.count}, workers: {args.workers}\nPrefix: {prefix}', flush=True)

    def write(i):
        start = time.perf_counter()
        try:
            r = session().post(url + '/query', json={'key': prefix+str(i), 'value': i}, timeout=args.timeout, allow_redirects=False)
            ms = (time.perf_counter()-start)*1000
            if r.status_code == 200:
                idx = r.json().get('leader_log_index')
                if type(idx) is int and idx > 0:
                    return i, ms, idx, None
                return i, ms, None, 'Invalid 200 response'
            return i, ms, None, f'HTTP {r.status_code}: {r.text[:150]}'
        except (requests.RequestException, ValueError) as e:
            return i, (time.perf_counter()-start)*1000, None, str(e)

    with cf.ThreadPoolExecutor(max_workers=args.workers) as pool:
        start = time.perf_counter()
        results = []
        for f in cf.as_completed([pool.submit(write, i) for i in range(args.count)]):
            results.append(f.result())
            if len(results) % 1000 == 0:
                print(f'Writes completed: {len(results)}/{args.count}', flush=True)
        elapsed = time.perf_counter()-start
        ok = [r for r in results if r[3] is None]
        errors = collections.Counter(r[3] for r in results if r[3] is not None)
        lat = [r[1] for r in ok]
        print(f'\nSuccessful: {len(ok)}\nFailed: {args.count-len(ok)}\nTime: {elapsed:.2f} s\nRPS: {len(ok)/elapsed:.2f}')
        if lat:
            print(f'Average: {sum(lat)/len(lat):.2f} ms')
            for p in (50,95,99):
                print(f'P{p}: {percentile(lat,p):.2f} ms')
        for error, count in errors.most_common(10):
            print(f'  {count} x {error}')
        indexes = [r[2] for r in ok]
        print(f'Unique successful indexes: {len(set(indexes))}/{len(indexes)}')
        print('\nVerifying successful writes...', flush=True)
        read_url = leader()
        def read(row):
            i = row[0]
            try:
                r = session().get(read_url+'/query', params={'key':prefix+str(i)}, timeout=args.timeout, allow_redirects=False)
                if r.status_code != 200:
                    return f'HTTP {r.status_code}'
                d = r.json()
                return None if d.get('key') == prefix+str(i) and type(d.get('value')) is int and d['value'] == i else 'Wrong value/key'
            except (requests.RequestException, ValueError) as e:
                return str(e)
        read_errors = collections.Counter(e for e in pool.map(read, ok) if e is not None)
        print(f'Correct values: {len(ok)-sum(read_errors.values())}/{len(ok)}')
        for error, count in read_errors.most_common(10):
            print(f'  {count} x {error}')

    print('\nChecking logs (up to 10 seconds for convergence)...', flush=True)
    deadline = time.monotonic()+10
    same = False
    while True:
        snapshots = {}
        for u in URLS:
            try:
                snapshots[u] = snapshot(u)
            except (requests.RequestException, ValueError, KeyError) as e:
                snapshots[u] = str(e)
        valid = [v for v in snapshots.values() if isinstance(v, tuple)]
        same = len(valid)==len(URLS) and all(v==valid[0] for v in valid)
        if same or time.monotonic() >= deadline:
            break
        time.sleep(0.5)
    for u,v in snapshots.items():
        print(f'{u}: commitIndex={v[0]}, entries={len(v[1])}' if isinstance(v,tuple) else f'{u}: unavailable ({v})')
    print(f'Logs identical: {same}')
    if len(ok)!=args.count or read_errors or not same or len(set(indexes))!=len(indexes):
        raise SystemExit(1)

if __name__ == '__main__':
    main()
