from dataclasses import dataclass

"""
slots=True only locks the structure (preventing you from adding new attributes dynamically).
frozen=True locks the values (making fields read-only).
"""


@dataclass(slots=True)
class Car:
    car_id: int
    driver_id: int
    model_id: int
    color_id: int
