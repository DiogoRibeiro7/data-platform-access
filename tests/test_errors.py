"""Errors name the policy and locations, keep their cause, and never carry a credential."""

from __future__ import annotations

import pickle

import pytest

from data_platform_access.errors import (
    MASK,
    AccessError,
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
    sanitise,
    shown,
)
from data_platform_access.policy import Policy

ERRORS = (NotInCache, VerificationFailed, PolicyRefused, PolicyNotSupported, ResolutionError)

# (text, sanitised text). Every credential below is an obvious example value.
SANITISED: list[tuple[str, str]] = [
    ("no URL here", "no URL here"),
    (
        "archive https://example.org/research/curated",
        "archive https://example.org/research/curated",
    ),
    ("https://user:example-password@example.org/a/b", "https://example.org/a/b"),
    ("https://example.org:8443/a?token=example-token#part", "https://example.org:8443/a"),
    (
        "https://example-bucket.s3.example.org/parquet/v1/x.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        "&X-Amz-Credential=EXAMPLEKEY%2F20260101&X-Amz-Signature=0123abcd",
        "https://example-bucket.s3.example.org/parquet/v1/x.parquet",
    ),
    ("s3://example-bucket/sha256/abc?versionId=1", "s3://example-bucket/sha256/abc"),
    ("https://example.org/a?opaque0123token", "https://example.org/a"),
    ("https://example.org/a#access-token-0123", "https://example.org/a"),
    ("http://[::1]:9000/p?q=1", "http://[::1]:9000/p"),
    ("file:///tmp/cache/raw", "file:///tmp/cache/raw"),
    ("key sha256/abc?X-Amz-Signature=0123 failed", "key sha256/abc failed"),
    ("token=example-token", f"token={MASK}"),
    ("api_key: example-key and more", f"api_key: {MASK} and more"),
    ("password='example password'", f"password={MASK}"),
    ("X-Amz-Signature=0123abcd", f"X-Amz-Signature={MASK}"),
    ("Authorization: Bearer example.token.value", f"Authorization: {MASK} {MASK}"),
    ("sent Bearer example.token.value", f"sent Bearer {MASK}"),
    ("aws_secret_access_key=EXAMPLESECRET", f"aws_secret_access_key={MASK}"),
]


@pytest.mark.parametrize(("text", "expected"), SANITISED)
def test_sanitise_removes_credentials_tokens_and_query_strings(text: str, expected: str) -> None:
    assert sanitise(text) == expected


@pytest.mark.parametrize("error", ERRORS)
def test_every_error_is_an_access_error_and_a_value_error(error: type[AccessError]) -> None:
    assert issubclass(error, AccessError)
    assert issubclass(error, ValueError)


def test_policy_not_supported_is_a_refusal() -> None:
    assert issubclass(PolicyNotSupported, PolicyRefused)


@pytest.mark.parametrize("error", ERRORS)
def test_the_message_names_the_policy_and_every_location_tried(error: type[AccessError]) -> None:
    raised = error(
        "The raw entry is missing.",
        policy=Policy.CANONICAL,
        locations=("cache /tmp/cache/raw", "archive s3://example-bucket/research/curated"),
    )
    assert raised.reason == "The raw entry is missing."
    assert raised.policy == "canonical"
    assert raised.locations == (
        "cache /tmp/cache/raw",
        "archive s3://example-bucket/research/curated",
    )
    assert str(raised) == (
        "The raw entry is missing. (policy: canonical; locations tried: cache /tmp/cache/raw, "
        "archive s3://example-bucket/research/curated)"
    )


def test_an_error_without_policy_or_location_says_so() -> None:
    assert str(AccessError("Failed.")) == "Failed. (policy: none; locations tried: none)"


def test_the_cause_is_kept_as_dunder_cause() -> None:
    cause = ConnectionError("connection reset by https://example.org/x?token=example-token")
    raised = ResolutionError("Reading failed.", policy=Policy.CANONICAL, cause=cause)
    assert raised.__cause__ is cause
    assert raised.__suppress_context__ is True
    with pytest.raises(ResolutionError) as caught:
        try:
            raise cause
        except ConnectionError as error:
            raise ResolutionError("Reading failed.") from error
    assert caught.value.__cause__ is cause


@pytest.mark.parametrize("error", ERRORS)
def test_messages_never_carry_credentials_tokens_signed_urls_or_query_strings(
    error: type[AccessError],
) -> None:
    secrets = ("example-password", "example-token", "0123abcd", "EXAMPLEKEY", "versionId")
    raised = error(
        "Reading https://user:example-password@example.org/a?token=example-token failed.",
        policy="https://example.org/?X-Amz-Signature=0123abcd",
        locations=(
            "archive https://example.org/b?X-Amz-Credential=EXAMPLEKEY&X-Amz-Signature=0123abcd",
            "mirror s3://example-bucket/sha256/x?versionId=7",
        ),
        cause=RuntimeError("token=example-token"),
    )
    text = str(raised) + raised.reason + str(raised.policy) + " ".join(raised.locations)
    for secret in secrets:
        assert secret not in text
    assert "?" not in text
    assert "https://example.org/a" in text and "s3://example-bucket/sha256/x" in text


def test_shown_values_are_sanitised_and_bounded() -> None:
    assert shown("latest") == "'latest'"
    assert shown("x" * 500).endswith("...") and len(shown("x" * 500)) == 80
    assert "example-token" not in shown("https://example.org/?token=example-token")
    assert shown("line\nbreak") == "'line\\nbreak'"


def test_a_long_or_unprintable_policy_name_is_bounded_and_printable() -> None:
    raised = PolicyRefused("Unknown policy.", policy="x\n" * 100)
    assert raised.policy is not None
    assert len(raised.policy) == 80 and "\n" not in raised.policy


@pytest.mark.parametrize("error", ERRORS)
def test_errors_survive_pickling(error: type[AccessError]) -> None:
    raised = error("Failed.", policy=Policy.OFFLINE, locations=("cache /tmp/cache/raw",))
    copy = pickle.loads(pickle.dumps(raised))
    assert type(copy) is error
    assert str(copy) == str(raised)
    assert (copy.reason, copy.policy, copy.locations) == (
        raised.reason,
        raised.policy,
        raised.locations,
    )
