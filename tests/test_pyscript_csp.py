import pathlib
import re

import pytest
from airflow.configuration import conf

import bluecore_airflow_common as common
from bluecore_airflow_common import pyscript

PROJECT_DIR = pathlib.Path(__file__).parents[1]
CONTRACTS = PROJECT_DIR / "docs" / "integration-contracts.md"


@pytest.fixture(autouse=True)
def airflow_at_root(monkeypatch):
    monkeypatch.setattr(conf, "get", lambda *args, **kwargs: "")


def directives(policy: str) -> dict[str, list[str]]:
    """A policy as {directive: [sources]}, ignoring spacing and line breaks"""
    parsed = {}
    for directive in policy.split(";"):
        name, *sources = directive.split()
        parsed[name] = sources
    return parsed


def documented_policy() -> tuple[str, str]:
    """The release and policy given in the contract doc's PyScript section"""
    section = CONTRACTS.read_text().split("## PyScript:")[1]
    found = re.search(r"For (\S+):\s*```\n(.*?)```", section, re.DOTALL)
    assert found, "no policy block found in the contract doc's PyScript section"
    return found[1], found[2]


def test_version_is_the_one_the_include_loads():
    """PYSCRIPT_VERSION is the release the rendered include loads."""
    html = common.templates().get_template("bluecore/_pyscript.html").render()

    assert f"https://pyscript.net/releases/{pyscript.PYSCRIPT_VERSION}/core.js" in html
    assert f"https://pyscript.net/releases/{pyscript.PYSCRIPT_VERSION}/core.css" in html


def test_policy_allows_the_pinned_release():
    """Scripts and styles may come from the pinned release directory only, so
    bumping the include with pyscript_sri.py moves the policy with it."""
    release = f"https://pyscript.net/releases/{pyscript.PYSCRIPT_VERSION}/"
    parsed = directives(pyscript.policy())

    assert release in parsed["script-src"]
    assert release in parsed["style-src"]
    assert not any(
        source.startswith("https://pyscript.net") and source != release
        for sources in parsed.values()
        for source in sources
    )


def test_policy_for_another_release():
    """policy(version) builds the policy for that release, and nothing else
    in it changes."""
    current = directives(pyscript.policy())
    other = directives(pyscript.policy("2099.1.1"))

    release = f"https://pyscript.net/releases/{pyscript.PYSCRIPT_VERSION}/"
    new_release = "https://pyscript.net/releases/2099.1.1/"
    for name, sources in current.items():
        assert other[name] == [new_release if s == release else s for s in sources]


def test_policy_matches_the_contract_doc():
    """The policy is the one the contract doc gives, which was checked in a
    browser. Changing either one without the other fails here."""
    version, documented = documented_policy()

    assert version == pyscript.PYSCRIPT_VERSION
    assert directives(pyscript.policy()) == directives(documented)


def test_policy_locks_down_objects_and_base():
    parsed = directives(pyscript.policy())

    assert parsed["object-src"] == ["'none'"]
    assert parsed["base-uri"] == ["'none'"]
    assert "*" not in [source for sources in parsed.values() for source in sources]


def test_csp_is_report_only_by_default():
    """The default is report-only, since the Airflow UI and other plugins
    share the origin and an enforcing policy could break them."""
    assert pyscript.csp() == (pyscript.CSP_REPORT_ONLY_HEADER, pyscript.policy())
    assert pyscript.CSP_REPORT_ONLY_HEADER == "Content-Security-Policy-Report-Only"


def test_csp_enforces_when_asked():
    assert pyscript.csp(report_only=False) == (pyscript.CSP_HEADER, pyscript.policy())
    assert pyscript.CSP_HEADER == "Content-Security-Policy"


@pytest.mark.parametrize(
    "template",
    [
        "<script></script>",
        '{% set pyscript_version = "1" %}\n{% set pyscript_version = "2" %}',
    ],
)
def test_version_must_be_set_exactly_once(tmp_path, monkeypatch, template):
    """A template with no version line, or two, is an error rather than a
    policy for an unknown release."""
    copy = tmp_path / "_pyscript.html"
    copy.write_text(template)
    monkeypatch.setattr(pyscript, "PYSCRIPT_TEMPLATE", copy)

    with pytest.raises(RuntimeError, match="pyscript_version"):
        pyscript._pinned_version()


def test_version_is_read_from_the_template(tmp_path, monkeypatch):
    copy = tmp_path / "_pyscript.html"
    copy.write_text('{% set pyscript_version = "2099.1.1" %}\n<script></script>')
    monkeypatch.setattr(pyscript, "PYSCRIPT_TEMPLATE", copy)

    assert pyscript._pinned_version() == "2099.1.1"


def test_extra_origin_goes_in_connect_src_only():
    """An extra origin is added to the end of connect-src, and no other
    directive changes."""
    base = directives(pyscript.policy())
    extra = directives(pyscript.policy(connect_src=["https://bcld.info"]))

    assert extra["connect-src"] == [*base["connect-src"], "https://bcld.info"]
    for name, sources in base.items():
        if name != "connect-src":
            assert extra[name] == sources


def test_extra_origins_keep_their_order_without_duplicates():
    parsed = directives(
        pyscript.policy(
            connect_src=[
                "https://bcld.info",
                "http://localhost:8000",
                "HTTPS://BCLD.info",
            ]
        )
    )

    assert parsed["connect-src"][-2:] == ["https://bcld.info", "http://localhost:8000"]


@pytest.mark.parametrize("port", ["1", "443", "65535"])
def test_ports_in_range_are_accepted(port):
    source = f"https://bcld.info:{port}"

    assert (
        directives(pyscript.policy(connect_src=[source]))["connect-src"][-1] == source
    )


@pytest.mark.parametrize(
    "source",
    [
        "https://bcld.info/",  # a path, even just "/"
        "https://bcld.info/works",
        "https://bcld.info?x=1",
        "https://*.bcld.info",
        "*",
        "'unsafe-inline'",
        "'self'",
        "https:",
        "bcld.info",  # no scheme
        "ftp://bcld.info",
        "https://user@bcld.info",
        "https://bcld.info;script-src",  # would inject a directive
        "https://bcld.info script-src",
        "http://bcld.info",  # plain http outside localhost
        "",
        "https://bcld.info:0",
        "https://bcld.info:65536",
        "https://bcld.info:99999",
        "https://bcld.info:\uff18\uff10",  # full-width digits
        "https://\u212aey.org",  # Kelvin sign, case-folds to "k"
        "https://\u017fite.org",  # long s, case-folds to "s"
    ],
)
def test_invalid_extra_sources_are_refused(source):
    with pytest.raises(ValueError, match="origin"):
        pyscript.policy(connect_src=[source])


def test_one_bad_source_refuses_the_whole_policy():
    with pytest.raises(ValueError):
        pyscript.policy(connect_src=["https://bcld.info", "https://bcld.info/x"])


def test_connect_src_must_be_a_list_not_a_string():
    with pytest.raises(TypeError, match="list of origins"):
        pyscript.policy(connect_src="https://bcld.info")


@pytest.mark.parametrize("report_only", [True, False])
def test_csp_passes_extra_origins_through(report_only):
    _, value = pyscript.csp(report_only=report_only, connect_src=["https://bcld.info"])

    assert value == pyscript.policy(connect_src=["https://bcld.info"])


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://bcld.info", "https://bcld.info"),
        ("https://bcld.info/", "https://bcld.info"),
        ("https://BCLD.info/works/abc?x=1#y", "https://bcld.info"),
        ("https://dev.bcld.info:8443/api", "https://dev.bcld.info:8443"),
        ("http://localhost:3000/", "http://localhost:3000"),
    ],
)
def test_origin_of_a_url(url, expected):
    assert pyscript.origin(url) == expected


@pytest.mark.parametrize(
    "url", ["http://bcld.info/", "https://user:pw@bcld.info/", "bcld.info", ""]
)
def test_origin_refuses_what_the_policy_would(url):
    with pytest.raises(ValueError):
        pyscript.origin(url)


@pytest.mark.parametrize(
    "call",
    [
        lambda: pyscript.origin("https://user:s3cret@bcld.info/works"),
        lambda: pyscript.policy(connect_src=["https://user:s3cret@bcld.info"]),
        lambda: pyscript.csp(connect_src=["https://s3cret@bcld.info"]),
    ],
    ids=["origin", "policy", "csp"],
)
def test_user_info_is_refused_without_quoting_it(call):
    with pytest.raises(ValueError, match="user info") as refused:
        call()

    assert "s3cret" not in str(refused.value)
    assert "bcld.info" not in str(refused.value)
