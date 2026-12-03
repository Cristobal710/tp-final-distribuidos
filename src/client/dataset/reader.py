import pyarrow.parquet as pq

ROWS_PER_READ = 2048


# Recorre un archivo Parquet de a bloques y devuelve cada fila tal cual, solo con las columnas pedidas o con todas.
def read_rows(path, columns=None, rows_per_read=ROWS_PER_READ):
    with pq.ParquetFile(path) as parquet_file:
        missing = [name for name in columns or [] if name.split(".", 1)[0] not in parquet_file.schema_arrow.names]
        if missing:
            raise ValueError(f"Faltan columnas en el archivo Parquet: {', '.join(missing)}")
        for batch in parquet_file.iter_batches(batch_size=rows_per_read, columns=columns):
            yield from batch.to_pylist()
