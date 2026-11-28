from abc import ABC, abstractmethod
from collections.abc import Iterator


class RecoveryLog(ABC):

    @abstractmethod
    def recover(self) -> Iterator[tuple[str, dict | None]]:
        pass

    @abstractmethod
    def append(self, client_id: str, record: dict) -> None:
        pass

    @abstractmethod
    def finish(self, client_id: str) -> None:
        pass

    # Devuelve los registros guardados de un cliente que todavia no termino, en el orden en que se escribieron.
    # No hay que escribir en el log mientras se recorre.
    @abstractmethod
    def read(self, client_id: str) -> Iterator[dict]:
        pass
