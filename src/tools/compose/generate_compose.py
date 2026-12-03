import argparse
import os
import re
import sys
from zipfile import BadZipFile, ZipFile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
COUNTS_FILE = os.path.join(ROOT, "nodes.env")
COMPOSE_FILE = os.path.join(ROOT, "docker-compose.yaml")

HEADER = """x-dataset: &dataset
  DATASET_ROWS_PER_PATTERN: ${DATASET_ROWS_PER_PATTERN:-0}

services:
  rabbitmq:
    build:
      context: ./src/rabbitmq
      dockerfile: Dockerfile
    image: tp-rabbitmq
    container_name: rabbitmq
    healthcheck:
      test: [CMD, su-exec, rabbitmq, rabbitmq-diagnostics, check_port_connectivity]
      interval: 5s
      timeout: 3s
      retries: 10
      start_period: 50s
    ports:
      - ${RABBITMQ_HOST_PORT:-5672}:5672
      - ${RABBITMQ_MANAGEMENT_HOST_PORT:-15672}:15672

  gateway:
    build:
      context: ./src
      dockerfile: gateway/Dockerfile
    image: tp-gateway
    container_name: gateway
    depends_on:
      rabbitmq:
        condition: service_healthy
    environment:
      GATEWAY_ID: 0
      CLASSIFIER_AMOUNT: {CLASSIFIER_AMOUNT}
      FILTER_BIOGRAPHY_AMOUNT: {FILTER_BIOGRAPHY_AMOUNT}
      IMAGE_DOWNLOADER_AMOUNT: {IMAGE_DOWNLOADER_AMOUNT}
      COMPARATOR_AMOUNT: {COMPARATOR_AMOUNT}
      IMAGE_DISK_RESERVE_BYTES: ${IMAGE_DISK_RESERVE_BYTES:-67108864}
      CLIENT_CONTROL_NODES: {CLIENT_CONTROL_NODES}

"""

FOOTER = """  expected:
    profiles: [tools]
    build:
      context: ./src
      dockerfile: tools/expected/Dockerfile
    image: tp-expected
    environment:
      <<: *dataset
    volumes:
      - ./results:/results
      - ./expected:/expected
      - ./datasets:/datasets
"""

IMAGE_DOWNLOADER_EXTRA = """      DOWNLOAD_INTERVAL_SECONDS: ${DOWNLOAD_INTERVAL_SECONDS:-0}
      IMAGE_DISK_RESERVE_BYTES: ${IMAGE_DISK_RESERVE_BYTES:-67108864}
"""

CACHE_EXTRA = """      CACHE_DATA_DIR: /data/cache
      CACHE_REQUIRE_MOUNT: 1
      CACHE_ELECTION_PORT: 9001
      IMAGE_TRANSFER_PORT: 9100
      IMAGE_DISK_RESERVE_BYTES: ${IMAGE_DISK_RESERVE_BYTES:-67108864}
    volumes:
      - ./.state/q2_cache:/data/cache
"""

NODES = [
    ("classifier", ["CLASSIFIER_AMOUNT"], ""),
    ("filter_biography", ["FILTER_BIOGRAPHY_AMOUNT"], ""),
    ("image_downloader", ["IMAGE_DOWNLOADER_AMOUNT"], IMAGE_DOWNLOADER_EXTRA),
    ("image_cache", ["IMAGE_CACHE_AMOUNT", "IMAGE_DOWNLOADER_AMOUNT"], CACHE_EXTRA),
    ("text_processor", ["TEXT_PROCESSOR_AMOUNT", "CLASSIFIER_AMOUNT", "WORD_COUNTER_AMOUNT", "AVERAGE_AMOUNT",
                        "COMPARATOR_AMOUNT"], ""),
    ("average", ["AVERAGE_AMOUNT", "TEXT_PROCESSOR_AMOUNT", "COMPARATOR_AMOUNT"], ""),
    ("comparator", ["COMPARATOR_AMOUNT", "TEXT_PROCESSOR_AMOUNT"], ""),
    ("word_counter", ["TEXT_PROCESSOR_AMOUNT", "JOIN_Q3_AMOUNT", "TOP20_AMOUNT"], ""),
    ("join_q3", ["WORD_COUNTER_AMOUNT"], ""),
    ("top20", ["WORD_COUNTER_AMOUNT"], ""),
]
COUNT_KEYS = {f"{name.upper()}_AMOUNT" for name, _, _ in NODES} | {"MONITOR_AMOUNT"}
STATEFUL_NODES = ("classifier", "filter_biography", "image_downloader", "text_processor", "average", "comparator",
                  "word_counter", "join_q3", "top20")
DOCKER_SOCKET = "/var/run/docker.sock"
KAGGLE = "kaggle"
DATASETS_DIR = os.path.join(ROOT, "datasets")
LOCAL_ZIP_FILE = os.path.join(DATASETS_DIR, "distr_dataset.zip")
DEFAULT_CLIENTS = [(KAGGLE, 0)]
CLIENT_KEY = re.compile(r"CLIENT_AMOUNT|CLIENT_\d+_(DATA|ROWS)")


def read_env(path):
    values = {}
    with open(path, encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if line and not line.startswith("#"):
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip()
    return values


def read_counts(path):
    counts = {key: value for key, value in read_env(path).items() if not CLIENT_KEY.fullmatch(key)}
    if set(counts) != COUNT_KEYS:
        raise ValueError(f"nodes.env tiene que definir exactamente {sorted(COUNT_KEYS)}")
    for key, value in counts.items():
        if not value.isdigit() or int(value) < 1:
            raise ValueError(f"{key} tiene que ser un entero mayor a 0: {value!r}")
    return {key: int(value) for key, value in counts.items()}


def read_clients(path, datasets_dir=DATASETS_DIR, local_zip=False):
    values = {key: value for key, value in read_env(path).items() if CLIENT_KEY.fullmatch(key)}
    amount = values.get("CLIENT_AMOUNT", "")
    if not amount.isdigit() or int(amount) < 1:
        raise ValueError(f"CLIENT_AMOUNT tiene que ser un entero mayor a 0: {amount!r}")
    amount = int(amount)
    keys = {"CLIENT_AMOUNT"} | {f"CLIENT_{index}_{field}" for index in range(amount) for field in ("DATA", "ROWS")}
    if set(values) != keys:
        raise ValueError(f"nodes.env tiene que definir CLIENT_<n>_DATA y CLIENT_<n>_ROWS para cada cliente, "
                         f"de 0 a {amount - 1}")
    clients = []
    for index in range(amount):
        source, rows = values[f"CLIENT_{index}_DATA"], values[f"CLIENT_{index}_ROWS"]
        if not rows.isdigit():
            raise ValueError(f"CLIENT_{index}_ROWS tiene que ser un entero mayor o igual a 0: {rows!r}")
        if not local_zip and source != KAGGLE and (not source or not source.replace("_", "").replace("-", "").isalnum()
                                 or not os.path.isdir(os.path.join(datasets_dir, source))):
            raise ValueError(f"CLIENT_{index}_DATA tiene que ser {KAGGLE} o una carpeta de datasets/: {source!r}")
        clients.append((source, int(rows)))
    return clients


def validate_local_zip(path):
    with ZipFile(path) as archive:
        for language in ("en", "fr"):
            name = f"{language}wiki/data/{language}wiki_namespace_0_00000.parquet"
            try:
                member = archive.getinfo(name)
            except KeyError:
                raise ValueError(f"Falta el archivo del dataset en el ZIP: {name}") from None
            if member.is_dir():
                raise ValueError(f"El archivo del dataset en el ZIP es un directorio: {name}")


def client_service(index, source, rows, local_zip=False):
    local = source != KAGGLE and not local_zip
    return (f"  client_{index}:\n"
            f"    build:\n"
            f"      context: ./src\n"
            f"      dockerfile: client/Dockerfile\n"
            f"    image: tp-client\n"
            f"    container_name: client_{index}\n"
            f"    depends_on:\n"
            f"      - gateway\n"
            f"    environment:\n"
            f"      SERVER_HOST: gateway\n"
            f"      MAX_BATCH_ROWS: 100\n"
            f"      RESULT_DIR: /results\n"
            f"      DATASET_ROWS_PER_PATTERN: {rows}\n"
            + ("      LOCAL_DATASET_ZIP: /datasets/distr_dataset.zip\n" if local_zip else "")
            + (f"      LOCAL_DATASET_DIR: /datasets/{source}\n" if local else "")
            + f"    volumes:\n"
            f"      - ./results/client_{index}:/results\n"
            + ("      - ./datasets/distr_dataset.zip:/datasets/distr_dataset.zip:ro\n" if local_zip else "")
            + ("      - ./datasets:/datasets:ro\n" if local else "")
            + "\n")


def service(name, index, amounts, extra, counts):
    if name in STATEFUL_NODES:
        extra += "      DATA_DIR: /data\n"
        if name in ("classifier", "filter_biography", "image_downloader", "text_processor", "word_counter", "join_q3",
                    "top20"):
            extra += "      OUTBOX_MAX_PENDING_BYTES: ${OUTBOX_MAX_PENDING_BYTES:-67108864}\n"
        extra += ("    volumes:\n"
                  f"      - ./.state/{name}_{index}:/data\n")
    variables = "".join(f"      {amount}: {counts[amount]}\n" for amount in amounts)
    return (f"  {name}_{index}:\n"
            f"    build:\n"
            f"      context: ./src\n"
            f"      dockerfile: nodes/{name}/Dockerfile\n"
            f"    container_name: {name}_{index}\n"
            f"    depends_on:\n"
            f"      rabbitmq:\n"
            f"        condition: service_healthy\n"
            f"    environment:\n"
            f"      {name.upper()}_ID: {index}\n"
            f"      HEARTBEAT_NAME: {name}_{index}\n"
            f"{variables}{extra}\n")


def monitor_service(index, counts, watched):
    dependencies = ''.join(f"      {name}:\n        condition: service_started\n" for name in watched)
    return (f"  monitor_{index}:\n"
            f"    build:\n"
            f"      context: ./src\n"
            f"      dockerfile: monitor/Dockerfile\n"
            f"    container_name: monitor_{index}\n"
            f"    stop_grace_period: 35s\n"
            f"    depends_on:\n"
            f"      rabbitmq:\n"
            f"        condition: service_healthy\n"
            f"{dependencies}"
            f"    environment:\n"
            f"      MONITOR_ID: {index}\n"
            f"      MONITOR_AMOUNT: {counts['MONITOR_AMOUNT']}\n"
            f"      WATCHED_NODES: {','.join(watched)}\n"
            f"      PING_INTERVAL_SECONDS: ${{MONITOR_PING_INTERVAL_SECONDS:-1}}\n"
            f"      MISSED_PINGS: ${{MONITOR_MISSED_PINGS:-10}}\n"
            f"      RESTART_GRACE_SECONDS: ${{MONITOR_RESTART_GRACE_SECONDS:-30}}\n"
            f"      MAX_CONCURRENT_RESTARTS: ${{MONITOR_MAX_CONCURRENT_RESTARTS:-2}}\n"
            f"      MONITOR_STATUS_ENABLED: ${{MONITOR_STATUS_ENABLED:-1}}\n"
            f"      MONITOR_STATUS_PORT: ${{MONITOR_STATUS_PORT:-9101}}\n"
            f"    volumes:\n"
            f"      - {DOCKER_SOCKET}:{DOCKER_SOCKET}\n\n")


def chaos_service(targets):
    return (f"  chaos_monkey:\n"
            f"    profiles: [chaos]\n"
            f"    build:\n"
            f"      context: ./src\n"
            f"      dockerfile: chaos_monkey/Dockerfile\n"
            f"    container_name: chaos_monkey\n"
            f"    environment:\n"
            f"      CHAOS_TARGETS: ${{CHAOS_TARGETS:-{','.join(targets)}}}\n"
            f"      CHAOS_INTERVAL_SECONDS: ${{CHAOS_INTERVAL_SECONDS:-30}}\n"
            f"      CHAOS_KILLS_PER_ROUND: ${{CHAOS_KILLS_PER_ROUND:-1}}\n"
            f"      CHAOS_SEED: ${{CHAOS_SEED:-}}\n"
            f"    volumes:\n"
            f"      - {DOCKER_SOCKET}:{DOCKER_SOCKET}\n\n")


def render(counts, clients=DEFAULT_CLIENTS, local_zip=False):
    header = HEADER
    for key in ("CLASSIFIER_AMOUNT", "FILTER_BIOGRAPHY_AMOUNT", "IMAGE_DOWNLOADER_AMOUNT", "COMPARATOR_AMOUNT"):
        header = header.replace(f"{{{key}}}", str(counts[key]))
    instances = [
        (name, index, amounts, extra)
        for name, amounts, extra in NODES
        for index in range(counts[f"{name.upper()}_AMOUNT"])
    ]
    services = "".join(service(name, index, amounts, extra, counts) for name, index, amounts, extra in instances)
    watched = [f"{name}_{index}" for name, index, _, _ in instances]
    subscribers = [f"{name}_{index}" for name, index, _, _ in instances if name in STATEFUL_NODES]
    header = header.replace("{CLIENT_CONTROL_NODES}", ",".join(subscribers))
    monitor_names = [f"monitor_{index}" for index in range(counts["MONITOR_AMOUNT"])]
    monitors = "".join(monitor_service(index, counts, watched) for index in range(counts["MONITOR_AMOUNT"]))
    client_services = "".join(client_service(index, source, rows, local_zip)
                              for index, (source, rows) in enumerate(clients))
    return header + services + monitors + chaos_service(watched + monitor_names) + client_services + FOOTER


def main(argv=None):
    parser = argparse.ArgumentParser(description="Genera Docker Compose a partir de nodes.env.")
    parser.add_argument("--local-zip", action="store_true", help="Usa datasets/distr_dataset.zip en todos los clientes.")
    args = parser.parse_args(argv)
    try:
        clients = read_clients(COUNTS_FILE, local_zip=args.local_zip)
        if args.local_zip:
            validate_local_zip(LOCAL_ZIP_FILE)
            rows = os.environ.get("DATASET_ROWS_PER_PATTERN")
            if rows is not None:
                if not rows.isdigit():
                    raise ValueError(f"DATASET_ROWS_PER_PATTERN tiene que ser un entero mayor o igual a 0: {rows!r}")
                clients = [(source, int(rows)) for source, _ in clients]
        compose = render(read_counts(COUNTS_FILE), clients, args.local_zip)
    except (OSError, ValueError, BadZipFile) as e:
        print(e, file=sys.stderr)
        return 1
    with open(COMPOSE_FILE, "w", newline="\n", encoding="utf-8") as file:
        file.write(compose)
    return 0


if __name__ == "__main__":
    sys.exit(main())
