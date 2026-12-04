"""
   Copyright 2026 InfAI (CC SES)

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
"""

import datetime
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pandas as pd
from operator_lib.util import Correction

from main import Operator

UTC = datetime.timezone.utc
T = datetime.datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
LOCAL_T = pd.Timestamp("2026-01-15 13:00")
EARLIER = LOCAL_T - pd.Timedelta(minutes=5)


def make_operator():
    op = Operator.__new__(Operator)
    op.power_list = [[EARLIER, 20.0], [LOCAL_T, 30.0]]
    op.energy_list = [[EARLIER, 1.0], [LOCAL_T, 2.0]]
    op.results_from_same_weather_forecast = [{"solar_forecast": 1, "solar_forecast_timestamp": "x"}]
    op.list_of_loads = []
    return op


def correct(op, data, selector="device_data", timestamp=T, deletion=False):
    return op.correct(data, selector, "dev", timestamp, Correction(previous=None, source="test", deletion=deletion))


def test_point_in_window_is_replaced():
    op = make_operator()
    assert correct(op, {"time": "x", "energy": 5.0, "power": 99.0}) is None
    assert op.power_list == [[EARLIER, 20.0], [LOCAL_T, 99.0]]
    assert op.energy_list == [[EARLIER, 1.0], [LOCAL_T, 5.0]]


def test_older_point_in_window_is_replaced():
    op = make_operator()
    correct(op, {"time": "x", "energy": 7.0, "power": 11.0}, timestamp=T - datetime.timedelta(minutes=5))
    assert op.power_list == [[EARLIER, 11.0], [LOCAL_T, 30.0]]
    assert op.energy_list == [[EARLIER, 7.0], [LOCAL_T, 2.0]]


def test_deletion_removes_the_point():
    op = make_operator()
    assert correct(op, None, deletion=True) is None
    assert op.power_list == [[EARLIER, 20.0]]
    assert op.energy_list == [[EARLIER, 1.0]]


def test_point_not_in_window_is_ignored():
    op = make_operator()
    correct(op, {"time": "x", "energy": 5.0, "power": 99.0}, timestamp=T - datetime.timedelta(days=1))
    correct(op, None, timestamp=T - datetime.timedelta(days=1), deletion=True)
    assert len(op.power_list) == 2 and op.power_list[0][1] == 20.0


def test_solar_forecast_is_ignored():
    op = make_operator()
    correct(op, {"solar_forecast": 9, "solar_forecast_timestamp": "y"}, selector="solar_forecast")
    assert op.results_from_same_weather_forecast == [{"solar_forecast": 1, "solar_forecast_timestamp": "x"}]
    assert op.power_list[-1][1] == 30.0
