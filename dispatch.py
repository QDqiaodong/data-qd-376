"""Durable dispatch between two versions of a checksum worker."""
import argparse
from contextlib import closing, contextmanager
import hashlib
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import sqlite3

KEY = re.compile(r'[A-Za-z0-9_-]{1,48}')
DIGEST = re.compile(r'[0-9a-f]{64}')
VERSIONS = ('v1', 'v2')
MAX_BODY = 16384


class Rejected(ValueError):
    def __init__(self, code, message):
        self.code = code
        super().__init__(message)


@contextmanager
def write(path):
    with closing(sqlite3.connect(path, timeout=4, isolation_level=None)) as conn, conn:
        conn.execute('PRAGMA synchronous=FULL')
        conn.execute('BEGIN IMMEDIATE')
        yield conn


def checksum(version, payload):
    data = payload.encode('utf-8')
    return hashlib.sha256(data if version == 'v1' else b'artifact\0' + data).hexdigest()


class Broker:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as conn, conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise RuntimeError('SQLite WAL is required')
            conn.execute('CREATE TABLE IF NOT EXISTS current (slot INTEGER PRIMARY KEY CHECK(slot=1), version TEXT NOT NULL)')
            conn.execute("INSERT OR IGNORE INTO current VALUES (1,'v1')")
            conn.execute('''CREATE TABLE IF NOT EXISTS job (
                id TEXT PRIMARY KEY, payload TEXT NOT NULL, version TEXT NOT NULL,
                holder TEXT, result TEXT)''')

    def dispatch(self, method, path, body):
        with write(self.path) as conn:
            if path == '/version':
                version, = conn.execute('SELECT version FROM current').fetchone()
                if method == 'GET':
                    return {'version': version}
                if method == 'PUT' and body in VERSIONS:
                    conn.execute('UPDATE current SET version=?', (body,))
                    return {'version': body}
                raise Rejected(400, 'invalid version request')
            parts = path.split('/')
            if len(parts) != 3 or not KEY.fullmatch(parts[2]):
                raise Rejected(404, 'unknown endpoint')
            name, key = parts[1:]
            if name == 'jobs':
                return self.job(conn, method, key, body)
            if method != 'POST' or key not in VERSIONS or type(body) is not dict:
                raise Rejected(400, 'invalid worker request')
            self.validate_worker(body.get('worker'))
            if name == 'take' and body.keys() == {'worker'}:
                return self.take(conn, key, body['worker'])
            if name == 'finish' and body.keys() == {'worker', 'id', 'digest'}:
                return self.finish(conn, key, body['worker'], body['id'], body['digest'])
            raise Rejected(404, 'unknown worker endpoint')

    def job(self, conn, method, key, body):
        row = conn.execute('SELECT payload,version,result FROM job WHERE id=?', (key,)).fetchone()
        if method == 'GET':
            if row is None:
                raise Rejected(404, 'unknown job')
            return {'version': row[1], 'digest': row[2]}
        if method != 'PUT' or type(body) is not str or not 1 <= len(body) <= 1024:
            raise Rejected(400, 'expected a payload of 1–1024 characters')
        try:
            body.encode('utf-8')
        except UnicodeEncodeError as exc:
            raise Rejected(400, 'invalid Unicode payload') from exc
        if row:
            if row[0] != body:
                raise Rejected(409, 'job identity conflict')
            return {'version': row[1], 'digest': row[2]}
        if conn.execute('SELECT count(*) FROM job').fetchone()[0] >= 2048:
            raise Rejected(507, 'job store capacity reached')
        version, = conn.execute('SELECT version FROM current').fetchone()
        conn.execute('INSERT INTO job VALUES (?,?,?,NULL,NULL)', (key, body, version))
        return {'version': version, 'digest': None}

    @staticmethod
    def validate_worker(worker):
        if type(worker) is not str or not KEY.fullmatch(worker):
            raise Rejected(400, 'invalid worker identity')

    def take(self, conn, version, worker):
        row = conn.execute('''SELECT id,payload FROM job WHERE version=? AND result IS NULL
            AND (holder IS NULL OR holder=?) ORDER BY holder IS NULL,rowid LIMIT 1''', (version, worker)).fetchone()
        if row is None:
            return None
        conn.execute('UPDATE job SET holder=? WHERE id=?', (worker, row[0]))
        return {'id': row[0], 'payload': row[1]}

    def finish(self, conn, version, worker, key, digest):
        if type(key) is not str or not KEY.fullmatch(key) or type(digest) is not str or not DIGEST.fullmatch(digest):
            raise Rejected(400, 'invalid completion')
        row = conn.execute('SELECT version,holder,payload,result FROM job WHERE id=?', (key,)).fetchone()
        if row is None or row[:2] != (version, worker):
            raise Rejected(409, 'job claimed by a different worker')
        if digest != checksum(version, row[2]):
            raise Rejected(409, 'incorrect result')
        conn.execute('UPDATE job SET result=? WHERE id=?', (digest, key))
        return {'version': version, 'digest': digest}


def send(endpoint, method, path, body=None):
    conn = HTTPConnection(endpoint, timeout=4)
    try:
        conn.request(method, path, json.dumps(body).encode() if body is not None else None)
        response = conn.getresponse()
        raw = response.read(MAX_BODY + 1)
        if len(raw) > MAX_BODY:
            raise ValueError('response too large')
        return response.status, json.loads(raw)
    finally:
        conn.close()


class Worker:
    def __init__(self, broker, version):
        self.broker, self.version = broker, version

    def dispatch(self, method, path, body):
        if method == 'GET' and path == '/version':
            return {'version': self.version}
        if method != 'POST' or path not in ('/take', '/finish'):
            raise Rejected(404, 'unknown worker endpoint')
        worker = {'worker': 'worker-' + self.version}
        if path == '/finish':
            if type(body) is not dict or body.keys() != {'id', 'payload'} or type(body['payload']) is not str:
                raise Rejected(400, 'expected a claimed job')
            worker.update(id=body['id'], digest=checksum(self.version, body['payload']))
        try:
            status, result = send(self.broker, 'POST', path + '/' + self.version, worker)
        except (OSError, HTTPException, ValueError) as exc:
            raise Rejected(503, 'broker unavailable') from exc
        if status != 200:
            raise Rejected(status, result['error'])
        return result


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(5)
        super().setup()

    def exchange(self):
        try:
            size = self.headers.get('Content-Length', '0')
            if (self.headers.get('Transfer-Encoding') or len(size) > 7
                    or not size.isascii() or not size.isdecimal()):
                raise Rejected(400, 'invalid request length')
            size = int(size)
            if size > MAX_BODY:
                raise Rejected(413, 'request too large')
            raw = self.rfile.read(size)
            if len(raw) != size:
                raise Rejected(400, 'truncated body')
            result = self.server.app.dispatch(self.command, self.path, json.loads(raw) if size else None)
            status = 200
        except Rejected as exc:
            status, result = exc.code, {'error': str(exc)}
        except (ValueError, RecursionError):
            status, result = 400, {'error': 'invalid request value'}
        except (OSError, sqlite3.Error):
            status, result = 503, {'error': 'store temporarily unavailable'}
        raw = json.dumps(result).encode()
        try:
            self.send_response(status)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(raw)
        except OSError:
            pass

    do_GET = do_POST = do_PUT = exchange

    def log_message(self, *_):
        pass


def server(app, host='127.0.0.1', port=0):
    listener = ThreadingHTTPServer((host, port), Handler)
    listener.app = app
    return listener


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('endpoint')
    cli.add_argument('--worker', choices=VERSIONS)
    cli.add_argument('--host', default='127.0.0.1')
    cli.add_argument('--port', type=int, default=8080)
    args = cli.parse_args()
    app = Worker(args.endpoint, args.worker) if args.worker else Broker(args.endpoint)
    with server(app, args.host, args.port) as service:
        service.serve_forever()


if __name__ == '__main__':
    main()
