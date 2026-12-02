from dataclasses import dataclass


@dataclass(slots=True)
class Car:
    car_id: int
    driver_id: int
    model_id: int
    color_id: int
