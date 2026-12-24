import asyncio
from collections import defaultdict


class Connection:
    def __init__(self, limit: int = 100) -> None:
        self.queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=limit)
        self.cells: set[str] = set()

    def offer(self, message: dict) -> None:
        if self.queue.full():
            self._drain()
            try:
                self.queue.put_nowait({"type": "reset", "reason": "slow_consumer"})
            except asyncio.QueueFull:
                return
            return
        self.queue.put_nowait(message)

    def _drain(self) -> None:
        while True:
            try:
                self.queue.get_nowait()
            except asyncio.QueueEmpty:
                return


class Hub:
    """One process fan-out. Each API replica reads the full change log."""

    def __init__(self) -> None:
        self._by_cell: dict[str, set[Connection]] = defaultdict(set)

    def subscribe(self, connection: Connection, cells: list[str]) -> None:
        self.drop(connection)
        for cell in cells:
            self._by_cell[cell].add(connection)
            connection.cells.add(cell)

    def drop(self, connection: Connection) -> None:
        for cell in list(connection.cells):
            self._by_cell[cell].discard(connection)
        connection.cells.clear()

    def broadcast(self, cell: str, message: dict) -> None:
        for connection in list(self._by_cell.get(cell, ())):
            connection.offer(message)

    def reset_all(self, reason: str) -> None:
        seen: set[Connection] = set()
        for connections in self._by_cell.values():
            for connection in list(connections):
                if connection in seen:
                    continue
                seen.add(connection)
                connection.offer({"type": "reset", "reason": reason})
