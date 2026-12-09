"""Exercise version cutover with independent service containers."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPException
from threading import Barrier
import time
from dispatch import send


def checked(endpoint, method, path, body=None, code=200):
    status, result = send(endpoint, method, path, body)
    if status != code:
        raise AssertionError(f'{method} {path}: {status} {result}, expected {code}')
    return result


def ready(endpoint):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        try:
            if send(endpoint, 'GET', '/version')[0] == 200:
                return
        except (OSError, HTTPException):
            pass
        time.sleep(0.05)
    raise TimeoutError(f'{endpoint} not ready')


def run(broker, old, new):
    for endpoint in (broker, old, new):
        ready(endpoint)
    assert checked(broker, 'PUT', '/jobs/held', 'first')['version'] == 'v1'
    held = checked(old, 'POST', '/take')
    assert held == {'id': 'held', 'payload': 'first'}
    gates = Barrier(5, timeout=10)

    def produce(worker):
        received = {}
        for number in range(20):
            if number in (2, 12):
                gates.wait()
            identifier = f'w{worker}-{number}'
            payload = f'page-{worker}:{number}'
            result = checked(broker, 'PUT', '/jobs/' + identifier, payload)
            received[identifier] = (payload, result['version'])
        return received

    with ThreadPoolExecutor(4) as pool:
        producers = [pool.submit(produce, n) for n in range(4)]
        try:
            gates.wait()
            assert checked(broker, 'PUT', '/version', 'v2') == {'version': 'v2'}
            assert checked(new, 'POST', '/finish', held, code=409)['error'] == 'job claimed by a different worker'
            assert checked(broker, 'GET', '/jobs/held')['digest'] is None
            gates.wait()
            receipts = {k: v for producer in producers for k, v in producer.result(timeout=10).items()}
        finally:
            gates.abort()

    assert 8 <= sum(version == 'v1' for _, version in receipts.values()) <= 48
    receipts['held'] = ('first', 'v1')
    done = {}
    for version, endpoint in (('v2', new), ('v1', old)):
        while job := checked(endpoint, 'POST', '/take'):
            identifier = job['id']
            assert identifier not in done and receipts[identifier] == (job['payload'], version)
            completion = checked(endpoint, 'POST', '/finish', job)
            prefix = b'artifact\0' if version == 'v2' else b''
            expected = hashlib.sha256(prefix + job['payload'].encode()).hexdigest()
            assert completion == {'version': version, 'digest': expected}
            assert checked(broker, 'GET', '/jobs/' + identifier) == completion
            done[identifier] = version
    assert set(done) == set(receipts)
    print(f'{len(done)} confirmed and verified jobs: v1={list(done.values()).count("v1")}, '
          f'v2={list(done.values()).count("v2")}; old in-flight job completed after cutover')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('broker')
    parser.add_argument('old')
    parser.add_argument('new')
    args = parser.parse_args()
    run(args.broker, args.old, args.new)
