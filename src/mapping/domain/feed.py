from dataclasses import dataclass, field


@dataclass
class ChangeFeed:
    """Per-cell sequence tracker used by subscribers.

    Duplicates are ignored. A gap means the client must catch up before
    applying the newer event, so a missed closure is not skipped.
    """

    sequences: dict[str, int] = field(default_factory=dict)
    features: dict[str, dict] = field(default_factory=dict)
    buffer: list[dict] = field(default_factory=list)
    ready: bool = False

    def install_snapshot(self, features: list[dict], sequences: dict[str, int]) -> None:
        self.sequences = dict(sequences)
        self.features = {}
        for feature in features:
            self._store(feature)
        self.ready = True
        pending = self.buffer
        self.buffer = []
        for event in pending:
            self.apply(event)

    def apply(self, event: dict) -> str:
        if not self.ready:
            self.buffer.append(event)
            return "buffered"
        cell = event["cell"]
        seq = int(event["seq"])
        last = self.sequences.get(cell, 0)
        if seq <= last:
            return "duplicate"
        if seq != last + 1:
            return "gap"
        self.sequences[cell] = seq
        self._store(event["feature"])
        return "applied"

    def _store(self, feature: dict) -> None:
        feature_id = feature["feature_id"]
        if feature["state"] in ("RETIRED", "EXPIRED"):
            self.features.pop(feature_id, None)
            return
        self.features[feature_id] = feature
