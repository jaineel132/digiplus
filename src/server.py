"""Console server: the page plus a small JSON API.

Usage: python src/server.py [port]          ->  http://localhost:8000
       python src/server.py --export docs   static copy (page + api/*.json) for GitHub Pages
"""
import json, os, shutil, sys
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


def document(body):
    """Every JSON document gets handover_ref first, live or exported."""
    return json.dumps({'handover_ref': HANDOVER_REF, **body}, separators=(',', ':')).encode()


def export(dest):
    """Write the page and every API response as static files, e.g. for GitHub Pages."""
    d = load()
    os.makedirs(os.path.join(dest, 'api'), exist_ok=True)
    shutil.copy(os.path.join(ROOT, 'web', 'index.html'), os.path.join(dest, 'index.html'))
    for route, fn in ROUTES.items():
        with open(os.path.join(dest, route.lstrip('/') + '.json'), 'wb') as f:
            f.write(document(fn(d)))
    open(os.path.join(dest, '.nojekyll'), 'w').close()   # serve files as-is on GitHub Pages
    print(f'static console written to {dest}/')


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=os.path.join(ROOT, 'web'), **kw)

    def send_json(self, code, body):
        data = document(body)
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = self.path.split('?')[0].removesuffix('.json')   # /api/summary and /api/summary.json both work
        if not path.startswith('/api/'):
            return super().do_GET()              # the page itself
        if path not in ROUTES:
            return self.send_json(404, {'error': f'unknown endpoint {path}', 'endpoints': sorted(ROUTES)})
        try:
            self.send_json(200, ROUTES[path](load()))
        except FileNotFoundError:
            self.send_json(503, {'error': 'out/results.json not found: run python src/pipeline.py first'})


if __name__ == '__main__':
    if sys.argv[1:2] == ['--export']:
        sys.exit(export(sys.argv[2] if len(sys.argv) > 2 else os.path.join(ROOT, 'docs')))
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    print(f'NOC console on http://localhost:{port}')
    ThreadingHTTPServer(('', port), Handler).serve_forever()
