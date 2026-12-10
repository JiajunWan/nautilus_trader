# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""Regression tests for the Alpaca Python binding declarations."""

import ast
from pathlib import Path

import pytest

from nautilus_trader.adapters import alpaca


@pytest.fixture(scope="module")
def stub() -> ast.Module:
    """Read the generated declarations shipped with the adapter."""
    path = Path(alpaca.__file__).with_suffix(".pyi")
    return ast.parse(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "enum",
    [
        alpaca.AlpacaEnvironment,
        alpaca.AlpacaStockFeed,
        alpaca.AlpacaOvernightFeed,
        alpaca.AlpacaOptionFeed,
    ],
)
def test_enum_members_match_runtime(stub: ast.Module, enum: type) -> None:
    """Preserve the Python spelling of every venue enum member."""
    enum_stub = next(
        node for node in stub.body if isinstance(node, ast.ClassDef) and node.name == enum.__name__
    )
    members = {
        target.id
        for node in enum_stub.body
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    assert members == {name for name, value in vars(enum).items() if isinstance(value, enum)}


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("request_option_catalog", "typing.Awaitable[list[dict[str, typing.Any]]]"),
        ("request_option_snapshots", "typing.Awaitable[dict[str, AlpacaOptionSnapshot]]"),
        ("request_option_chain_snapshot", "typing.Awaitable[dict[str, AlpacaOptionSnapshot]]"),
    ],
)
def test_option_request_return_type(stub: ast.Module, name: str, expected: str) -> None:
    """Preserve the result type behind each native awaitable."""
    function = next(
        node for node in stub.body if isinstance(node, ast.FunctionDef) and node.name == name
    )
    assert function.returns is not None
    assert ast.unparse(function.returns) == expected
