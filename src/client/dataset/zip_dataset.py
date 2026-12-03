from zipfile import ZipFile


class ZipDataset:
    """Read the numbered dataset files directly from a shared, read-only ZIP."""

    def __init__(self, archive_path, file_patterns, files_per_pattern=0):
        self._archive_path = archive_path
        self._file_patterns = file_patterns
        self._files_per_pattern = files_per_pattern
        self._skipped_patterns = set()

    def skip_pattern(self, pattern):
        self._skipped_patterns.add(pattern)

    def files(self):
        with ZipFile(self._archive_path) as archive:
            for pattern in self._file_patterns:
                index = 0
                while (pattern not in self._skipped_patterns
                       and (self._files_per_pattern == 0 or index < self._files_per_pattern)):
                    name = pattern.format(index)
                    try:
                        member = archive.getinfo(name)
                    except KeyError:
                        if index == 0:
                            raise ValueError(f"Falta el archivo del dataset en el ZIP: {name}") from None
                        break
                    with archive.open(member) as source:
                        yield pattern, name, source
                    index += 1
