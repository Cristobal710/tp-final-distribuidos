"""Read immutable cache blobs only; the warm phase separately proves URL reuse."""
import json
import time
from pathlib import Path

from tests.q2_images import cached_image_path, file_identity

root = Path('/test_artifacts')
cold = json.loads((root / 'cold/report.json').read_text())
started = time.monotonic()
checked = []
for client in cold['clients'].values():
    for _, article_url, digest, size in client['actual']:
        path = cached_image_path('/cache', digest)
        assert file_identity(path) == (digest, size), f'Corrupt/missing committed cache blob: {digest}'
        checked.append({'url': client['image_urls'][article_url], 'bytes': size, 'sha256': digest})
report = {'passed': bool(checked), 'images_checked': len(checked), 'http_requests': 0,
          'elapsed_seconds': time.monotonic() - started, 'images': checked}
(root / 'warm-cache-check.json').write_text(json.dumps(report, indent=2))
print(json.dumps(report, indent=2), flush=True)
