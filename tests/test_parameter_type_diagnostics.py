"""Unsupported bind errors identify types without formatting parameter values."""

from __future__ import annotations

import datetime
import uuid
from collections.abc import Callable
from typing import Any

import pytest

from pycubrid._cursor_common import bind_parameters
from pycubrid._prepared_binding import _encode_prepared_scalar
from pycubrid.exceptions import ProgrammingError


class _UnformattableParameter:
    def __str__(self) -> str:
        raise AssertionError("parameter values must not be converted to strings")

    def __repr__(self) -> str:
        raise AssertionError("parameter values must not be represented")

    def __format__(self, spec: str) -> str:
        raise AssertionError("parameter values must not be formatted")


class _SpoofedString(_UnformattableParameter):
    @property
    def __class__(self) -> type:
        return str


class _NameHookMeta(type):
    @property
    def __name__(cls) -> str:
        raise AssertionError("metaclass hooks must not build the diagnostic")


class _NameHookParameter(_UnformattableParameter, metaclass=_NameHookMeta):
    pass


class _NameString(str):
    def __str__(self) -> str:
        raise AssertionError("type-name string hooks must not run")

    def __format__(self, spec: str) -> str:
        raise AssertionError("type-name format hooks must not run")


class _StringNameParameter(_UnformattableParameter):
    pass


_StringNameParameter.__name__ = _NameString("_StringNameParameter")


@pytest.fixture(params=("literal", "prepared"))
def binding_path(request: pytest.FixtureRequest) -> tuple[Callable[[Any], Any], str]:
    if request.param == "literal":
        return lambda value: bind_parameters("SELECT ?", (value,)), "unsupported parameter type"
    return _encode_prepared_scalar, "unsupported prepared parameter type"


@pytest.mark.parametrize(
    ("value", "type_name"),
    [
        pytest.param(uuid.UUID(int=1), "UUID", id="uuid"),
        pytest.param(datetime.timedelta(seconds=30), "timedelta", id="timedelta"),
        pytest.param(_UnformattableParameter(), "_UnformattableParameter", id="custom-object"),
        pytest.param(_SpoofedString(), "_SpoofedString", id="spoofed-class"),
        pytest.param(_NameHookParameter(), "_NameHookParameter", id="metaclass-name-hook"),
        pytest.param(_StringNameParameter(), "_StringNameParameter", id="string-name-hooks"),
    ],
)
def test_unsupported_parameter_identifies_actual_type(
    binding_path: tuple[Callable[[Any], Any], str], value: Any, type_name: str
) -> None:
    bind, prefix = binding_path
    with pytest.raises(ProgrammingError) as error:
        bind(value)
    assert str(error.value) == f"{prefix}: {type_name}"
