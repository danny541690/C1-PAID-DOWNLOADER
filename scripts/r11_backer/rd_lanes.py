"""Assign an execution slot without changing a task's source classification."""

from .rc_schedule import LANES


def execution_lane(logical, occupied, assigned):
    return min((lane for lane in LANES if lane not in occupied),
               key=lambda lane: (assigned.get(lane, 0), lane != logical, lane))
