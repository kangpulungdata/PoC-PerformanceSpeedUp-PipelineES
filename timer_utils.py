from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Dict


@dataclass
class StepTimer:
    """Collects wall-clock durations for named steps.

    Use with the `measure` context manager. Example:

        timer = StepTimer()
        with timer.measure("load_elasticsearch"):
            ...
        print(timer.summary_seconds())
    """

    durations_sec: Dict[str, float] = field(default_factory=dict)

    @contextmanager
    def measure(self, name: str):
        start = time.perf_counter()
        try:
            yield
        finally:
            end = time.perf_counter()
            self.durations_sec[name] = self.durations_sec.get(name, 0.0) + (end - start)

    def summary_seconds(self) -> Dict[str, float]:
        return dict(self.durations_sec)

    def total_seconds(self) -> float:
        return sum(self.durations_sec.values())

