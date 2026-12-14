"""Console server: the page plus a small JSON API. Usage: python src/server.py  ->  http://localhost:8000"""
import json, os, sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # repository folder
RESULTS = os.path.join(ROOT, 'out', 'results.json')
HANDOVER_REF = 'NOC-2601'    # output contract: in every JSON document the API returns


def load():
    with open(RESULTS) as f:   # read per request, so a pipeline re-run shows up on refresh
        return json.load(f)


ROUTES = {
    '/api/summary': lambda d: {'summary': d['summary'], 'pipeline': d['pipeline'], 'maintenance': d['maintenance'],
                               'feed_start': d['feed_start'], 'intervals': d['intervals'], 'day2_start': d['day2_start']},
    '/api/incidents': lambda d: {'incidents': d['incidents']},
    '/api/sleeping': lambda d: {'sleeping': d['sleeping']},
    '/api/cells': lambda d: {'cells': d['cells']},
}


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=os.path.join(ROOT, 'web'), **kw)

    def send_json(self, code, body):
        data = json.dumps({'handover_ref': HANDOVER_REF, **body}, separators=(',', ':')).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = self.path.split('?')[0]
        if not path.startswith('/api/'):
            return super().do_GET()              # the page itself
        if path not in ROUTES:
            return self.send_json(404, {'error': f'unknown endpoint {path}', 'endpoints': sorted(ROUTES)})
        try:
            self.send_json(200, ROUTES[path](load()))
        except FileNotFoundError:
            self.send_json(503, {'error': 'out/results.json not found: run python src/pipeline.py first'})


if __name__ == '__main__':
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    print(f'NOC console on http://localhost:{port}')
    ThreadingHTTPServer(('', port), Handler).serve_forever()
