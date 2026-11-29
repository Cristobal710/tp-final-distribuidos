import csv
import gzip
import json
import tempfile
import unittest
from pathlib import Path

from tests.q2_live.inputs import prepare_inputs


class Q2LiveInputsTest(unittest.TestCase):
    def test_distinct_images_split_across_clients_with_matching_expectations(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / 'images.csv.gz'
            with gzip.open(source, 'wt', newline='') as file:
                writer = csv.writer(file)
                writer.writerow(['name', 'url', 'image_url'])
                writer.writerow(['duplicate', 'https://article/duplicate', 'https://image/0'])
                for index in range(110):
                    writer.writerow([f'Person {index}', f'https://article/{index}', f'https://image/{index}'])
            sizes = prepare_inputs(source, 100, root / 'inputs')
            self.assertEqual(sizes, {'client_0': 50, 'client_1': 50})
            urls = []
            for subset in sizes:
                directory = root / 'inputs' / subset
                articles = json.loads((directory / 'articles.json').read_text())
                with (directory / 'expected/q2.csv').open() as file:
                    expected = list(csv.DictReader(file))
                self.assertEqual([(row['name'], row['url'], row['image']['content_url']) for row in articles],
                                 [(row['name'], row['url'], row['image_url']) for row in expected])
                self.assertTrue(all('Biography' in json.dumps(row['sections']) for row in articles))
                urls.extend(row['image']['content_url'] for row in articles)
            self.assertEqual(len(set(urls)), 100)

    def test_insufficient_distinct_images_fail_before_writing_inputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / 'images.csv'
            source.write_text('name,url,image_url\nA,https://article/a,https://image/a\n'
                              'B,https://article/b,https://image/a\n')
            with self.assertRaisesRegex(ValueError, 'only 1 distinct candidates'):
                prepare_inputs(source, 100, root / 'inputs')
            self.assertFalse((root / 'inputs').exists())

    def test_one_image_uses_one_client(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / 'images.csv'
            source.write_text('name,url,image_url\nA,https://article/a,https://image/a\n')
            self.assertEqual(prepare_inputs(source, 1, root / 'inputs'), {'client_0': 1})


if __name__ == '__main__':
    unittest.main()
