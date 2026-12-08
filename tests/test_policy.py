"""Policies are named exactly; the three implemented ones pass and the others are refused."""

from __future__ import annotations

from enum import StrEnum

import pytest

from data_platform_access.errors import PolicyNotSupported, PolicyRefused
from data_platform_access.policy import (
    CANONICAL_READS,
    DEFAULT_POLICY,
    ROUTED_POLICIES,
    SUPPORTED_POLICIES,
    Policy,
    parse_policy,
    require_supported,
)

NAMES = ("offline", "canonical", "local", "preferred", "remote", "hybrid")
UNSUPPORTED = (Policy.PREFERRED, Policy.REMOTE, Policy.HYBRID)


def test_the_six_policies_of_adr_0006_are_defined() -> None:
    assert issubclass(Policy, StrEnum)
    assert tuple(policy.value for policy in Policy) == NAMES
    assert [policy.name for policy in Policy] == [name.upper() for name in NAMES]


def test_offline_canonical_and_local_are_implemented_and_canonical_is_the_default() -> None:
    assert {Policy.OFFLINE, Policy.CANONICAL, Policy.LOCAL} == SUPPORTED_POLICIES
    assert DEFAULT_POLICY is Policy.CANONICAL


def test_local_reads_as_canonical_and_only_hybrid_is_refused_by_the_router() -> None:
    assert {Policy.CANONICAL, Policy.LOCAL} == CANONICAL_READS
    assert set(Policy) - ROUTED_POLICIES == {Policy.HYBRID}


@pytest.mark.parametrize("name", NAMES)
def test_parsing_accepts_each_exact_name_and_the_member(name: str) -> None:
    assert parse_policy(name) is Policy(name)
    assert parse_policy(Policy(name)) is Policy(name)


@pytest.mark.parametrize(
    "name",
    ["Offline", "OFFLINE", " offline", "offline ", "canonical\n", "default", "latest", "", "cache"],
)
def test_parsing_refuses_anything_but_an_exact_name(name: str) -> None:
    with pytest.raises(PolicyRefused) as raised:
        parse_policy(name)
    assert type(raised.value) is PolicyRefused
    assert "the policies are offline, canonical, local, preferred, remote, hybrid" in str(
        raised.value
    )


@pytest.mark.parametrize("value", [None, 1, b"offline", ["offline"]])
def test_parsing_refuses_other_types(value: object) -> None:
    with pytest.raises(TypeError):
        parse_policy(value)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "policy", [Policy.OFFLINE, Policy.CANONICAL, Policy.LOCAL, "offline", "canonical", "local"]
)
def test_the_implemented_policies_are_returned_unchanged(policy: Policy | str) -> None:
    assert require_supported(policy) is Policy(policy)


@pytest.mark.parametrize("policy", UNSUPPORTED)
def test_every_other_policy_is_refused_never_lowered(policy: Policy) -> None:
    for value in (policy, policy.value):
        with pytest.raises(PolicyNotSupported) as raised:
            require_supported(value)
        assert raised.value.policy == policy.value
        assert raised.value.locations == ()
        assert f"Retrieval policy {policy.value} is not implemented" in str(raised.value)
        assert "refused rather than replaced by another policy" in str(raised.value)


def test_an_unknown_name_is_refused_but_not_reported_as_unsupported() -> None:
    with pytest.raises(PolicyRefused) as raised:
        require_supported("Preferred")
    assert not isinstance(raised.value, PolicyNotSupported)
