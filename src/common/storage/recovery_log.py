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
