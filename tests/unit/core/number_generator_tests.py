import pytest

from spark_kafka_project.core.number_generator import (
    RandomDigitsGenerator,
    UniqueDigitsGenerator,
)


@pytest.mark.parametrize("digits", [1, 7, 9])
def test_requested_length_valid(digits: int) -> None:
    num_generator = RandomDigitsGenerator(digits)

    for _ in range(100):
        num_len = len(str(next(num_generator)))
        assert num_len == digits


@pytest.mark.parametrize("digits", [0, int(-1.5), -10_000])
def test_random_digits_generator_rejects_value(digits: int) -> None:
    with pytest.raises(ValueError):
        RandomDigitsGenerator(digits)


@pytest.mark.parametrize("digits", [None, True, False, -1.5, "101"])
def test_random_digits_generator_rejects_type(digits: object) -> None:
    with pytest.raises(TypeError):
        RandomDigitsGenerator(digits)  # pyright: ignore[reportArgumentType]


@pytest.mark.parametrize("digits", [1, 7, 9])
@pytest.mark.parametrize("batch_size", [1, 7, 9])
def test_unique_digits_generator_produces_no_duplicates(
    digits: int, batch_size: int
) -> None:
    generator = UniqueDigitsGenerator(digits=digits, seed=42, max_ids=batch_size)

    values = {next(generator) for _ in range(batch_size)}

    assert len(values) == batch_size


def test_unique_digits_generator_returns_each_single_digit_once() -> None:
    generator = UniqueDigitsGenerator(digits=1, seed=42, max_ids=9)

    assert {next(generator) for _ in range(9)} == set(range(1, 10))
