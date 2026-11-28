import csv
import hashlib
import json
from pathlib import Path


def cached_image_path(directory, digest):
    """The elected cache stores immutable blobs by content, independently of URL."""
    return Path(directory) / "blobs" / (digest + ".bin")


def file_identity(path):
    digest, size = hashlib.sha256(), 0
    with Path(path).open("rb") as source:
        while chunk := source.read(65536):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def validate_images(directory, expected_csv, cache_directory=None):
    directory = Path(directory)
    with Path(expected_csv).open(newline="") as source:
        image_urls = {row["url"]: row["image_url"] for row in csv.DictReader(source)}
    problems, count = [], 0
    results = directory / "q2.jsonl"
    if not results.exists():
        return {"passed": False, "images_checked": 0, "problems": ["Missing Q2 result file"]}
    with results.open() as source:
        for line in source:
            if not line.strip():
                continue
            count += 1
            try:
                _, url, digest, size = json.loads(line)
                if url not in image_urls:
                    raise ValueError(f"Unexpected article URL: {url}")
                if (not isinstance(digest, str) or len(digest) != 64
                        or any(character not in "0123456789abcdef" for character in digest)):
                    raise ValueError(f"Invalid image digest for {url}")
                if type(size) is not int or size <= 0:
                    raise ValueError(f"Invalid image size for {url}")
                expected = digest, size
                if file_identity(directory / "images" / f"{digest}.png") != expected:
                    raise ValueError(f"Corrupt received image: {url}")
                if cache_directory is not None and file_identity(cached_image_path(cache_directory, digest)) != expected:
                    raise ValueError(f"Cached and received image differ: {url}")
            except (OSError, ValueError, TypeError) as error:
                problems.append(str(error))
    return {"passed": not problems, "images_checked": count, "problems": problems}
