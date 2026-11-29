"""Build Q2-only articles from distinct image URLs in the expected CSV."""
import csv
import gzip
import json
from pathlib import Path


def prepare_inputs(source, count, destination):
    source, destination = Path(source), Path(destination)
    opener = gzip.open if source.suffix == '.gz' else open
    selected, images, articles = [], set(), set()
    with opener(source, 'rt', newline='') as file:
        reader = csv.DictReader(file)
        if not {'name', 'url', 'image_url'} <= set(reader.fieldnames or []):
            raise ValueError('Image CSV needs name, url and image_url columns')
        for row in reader:
            if (not all(row.get(key) for key in ('name', 'url', 'image_url'))
                    or not row['image_url'].startswith(('http://', 'https://'))
                    or row['image_url'] in images or row['url'] in articles):
                continue
            selected.append({key: row[key] for key in ('name', 'url', 'image_url')})
            images.add(row['image_url'])
            articles.add(row['url'])
            if len(selected) == count:
                break
    if len(selected) != count:
        raise ValueError(f'Image CSV has only {len(selected)} distinct candidates; requested {count}')
    sizes = {}
    for index in range(min(2, count)):
        subset = f'client_{index}'
        rows = selected[index::min(2, count)]
        directory = destination / subset
        (directory / 'expected').mkdir(parents=True)
        with (directory / 'expected/q2.csv').open('w', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=['name', 'url', 'image_url'])
            writer.writeheader()
            writer.writerows(rows)
        (directory / 'articles.json').write_text(json.dumps([
            dict(name=row['name'], url=row['url'], in_language={'identifier': 'en'},
                 date_created='2019-01-01T00:00:00', date_modified=None, abstract=None,
                 sections=[{'name': 'Biography'}], image={'content_url': row['image_url']})
            for row in rows
        ], ensure_ascii=False))
        sizes[subset] = len(rows)
    return sizes
