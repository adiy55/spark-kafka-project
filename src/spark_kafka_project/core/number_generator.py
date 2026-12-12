import random

"""
ASSUMPTION: The numbers generated do not have leading zeros! This is because they will
            be truncated and end up shorter than the specified number of digits. 
"""


class RandomNumberGenerator:
    def __init__(self, min: int, max: int, seed: int = 42) -> None:
        self._rng = random.Random(seed)
        self._min = min
        self._max = max

    def __next__(self) -> int:
        return self._rng.randint(self._min, self._max)


class RandomDigitsGenerator(RandomNumberGenerator):
    """Generate random integers with a fixed number of decimal digits.

    Args:
        digits (int): Positive number of decimal digits in each integer.
        seed (int): Seed used to reproduce the same sequence.
    """

    def __init__(self, digits: int, seed: int = 42) -> None:
        if not isinstance(digits, int) or isinstance(digits, bool):
            raise TypeError(
                f"Expected an integer, got {digits=} ({type(digits).__name__})"
            )
        if digits < 1:
            raise ValueError(f"Expected a value of at least 1, got {digits=}")

        self._min = 10 ** (digits - 1)
        self._max = 10**digits - 1
        super().__init__(min=self._min, max=self._max, seed=seed)


class UniqueDigitsGenerator(RandomDigitsGenerator):
    """Generate a finite sequence of distinct random integers of fixed width.

    Args:
        digits (int): Positive number of decimal digits in each integer.
        seed (int): Seed used to reproduce the same sequence.
        max_ids (int): Number of distinct integers to generate.

    Raises:
        ValueError: If the requested count is negative or exceeds the pool
            of integers with the specified number of digits.
    """

    def __init__(self, digits: int, seed: int = 42, max_ids: int = 10_000) -> None:
        super().__init__(digits=digits, seed=seed)

        # sample creates a pool of unique IDs
        self._pool = self._rng.sample(range(self._min, self._max + 1), k=max_ids)

    def __next__(self) -> int:
        if not self._pool:
            raise Exception("No more unique IDs available.")
        return self._pool.pop()
