import random


class UIDGenerator:
    def __init__(self, digits: int, max_ids: int = 10_000):
        start = 10 ** (digits - 1)
        stop = 10**digits
        # sample creates a pool of unique IDs
        self._pool = random.sample(range(start, stop), k=max_ids)

    def next_id(self) -> int:
        return self._pool.pop()
