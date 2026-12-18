"""The Content-Security-Policy for plugin pages that run PyScript

``bluecore/_pyscript.html`` pins ``core.js`` and ``core.css`` with Subresource
Integrity. Everything they load after that (PyScript's own chunks, Pyodide,
packages from PyPI) has no hash, so a page that includes the template should
also send this policy to limit where those can come from::

    from bluecore_airflow_common import pyscript

    name, value = pyscript.csp()
    response.headers[name] = value

A page that fetches from another origin passes it::
    pyscript.csp(connect_src=[pyscript.origin(settings.public_url)]).

The policy is the one in ``docs/integration-contracts.md``, which was checked
in a browser with RDFLib running in a worker. It is built for the release the
template pins, so bumping PyScript with ``scripts/pyscript_sri.py`` moves the
policy too.
"""

import re
from collections.abc import Iterable
from urllib.parse import urlsplit

from bluecore_airflow_common import TEMPLATES_DIR

PYSCRIPT_TEMPLATE = TEMPLATES_DIR / "bluecore" / "_pyscript.html"

CSP_HEADER = "Content-Security-Policy"
CSP_REPORT_ONLY_HEADER = "Content-Security-Policy-Report-Only"

PYSCRIPT_RELEASES = "https://pyscript.net/releases"
PYODIDE = "https://cdn.jsdelivr.net/pyodide/"
PYPI = ("https://pypi.org", "https://files.pythonhosted.org")
# An origin and nothing else: scheme, host and an optional port, in ASCII. No
# path, query, wildcard, user info or CSP keyword can match. Without re.ASCII,
# \d matches any Unicode digit and IGNORECASE lets [a-z] match letters such as
# the Kelvin sign, neither of which can go in a response header.
_ORIGIN = re.compile(
    r"(https?)://([a-z0-9-]+(?:\.[a-z0-9-]+)*)(?::(\d{1,5}))?",
    re.IGNORECASE | re.ASCII,
)

# The only hosts an extra connect-src origin may reach over plain http.
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1"})

_VERSION_SETTING = re.compile(r'\{% set pyscript_version = "([^"]+)" %\}')


def _pinned_version() -> str:
    """The PyScript release ``_pyscript.html`` loads"""
    found = _VERSION_SETTING.findall(PYSCRIPT_TEMPLATE.read_text())
    if len(found) != 1:
        raise RuntimeError(
            f"expected one pyscript_version in {PYSCRIPT_TEMPLATE}, found {len(found)}"
        )
    return found[0]


PYSCRIPT_VERSION = _pinned_version()


def _checked_origin(source: str) -> str:
    """``source`` if it's an origin a plugin may add to ``connect-src``

    Raises ValueError for anything else, so a plugin can't widen the policy by
    accident: a path, query, wildcard or keyword, a port outside 1-65535, or
    plain http to a host that isn't local. A source with user info is refused
    without quoting it, so a password in a URL never reaches a log.
    """
    if "@" in source:
        raise ValueError("an origin can't carry user info (user:password@)")
    found = _ORIGIN.fullmatch(source)
    if found is None:
        raise ValueError(f"not an origin (scheme, host and optional port): {source!r}")
    if found[3] is not None and not 1 <= int(found[3]) <= 65535:
        raise ValueError(f"an origin's port must be 1-65535: {source!r}")
    if found[1].lower() == "http" and found[2].lower() not in LOCAL_HOSTS:
        raise ValueError(f"an origin other than localhost must use https: {source!r}")
    return source.lower()


def origin(url: str) -> str:
    """The origin of ``url``, to pass as a ``connect_src`` source

    ``origin(settings.public_url)`` turns ``BLUECORE_URL`` into, say,
    ``https://bcld.info``, so each plugin doesn't parse it on its own.
    """
    parts = urlsplit(url)
    return _checked_origin(f"{parts.scheme}://{parts.netloc}")


def policy(version: str = PYSCRIPT_VERSION, connect_src: Iterable[str] = ()) -> str:
    """The Content-Security-Policy value for a page that runs PyScript ``version``

    ``connect_src`` adds origins the page's own code fetches from, such as
    Blue Core for RDF (see ``origin``). They go in ``connect-src`` only, after
    the shared sources. With none, the policy is the documented one.

    Two sources look loose but can't be dropped (see the contract doc):
    ``'unsafe-eval'``, because PyScript builds its hooks with ``new Function``
    before any Python runs, and ``blob:`` in ``connect-src``, because a worker
    is fetched from a ``blob:`` URL.
    """
    release = f"{PYSCRIPT_RELEASES}/{version}/"
    if isinstance(connect_src, str):
        raise TypeError("connect_src takes a list of origins, not one string")
    extra = dict.fromkeys(_checked_origin(source) for source in connect_src)
    directives = {
        "script-src": [
            "'self'",
            release,
            PYODIDE,
            "'wasm-unsafe-eval'",
            "'unsafe-eval'",
        ],
        "style-src": ["'self'", release],
        "connect-src": ["'self'", "blob:", PYODIDE, *PYPI, *extra],
        "worker-src": ["'self'", "blob:"],
        "object-src": ["'none'"],
        "base-uri": ["'none'"],
    }
    return "; ".join(
        f"{name} {' '.join(sources)}" for name, sources in directives.items()
    )


def csp(report_only: bool = True, connect_src: Iterable[str] = ()) -> tuple[str, str]:
    """The header name and value to send with a page that runs PyScript

    Report-only by default: the Airflow UI and other plugins share the origin,
    so run the policy report-only on bluecore-stack before enforcing it.
    """
    name = CSP_REPORT_ONLY_HEADER if report_only else CSP_HEADER
    return name, policy(connect_src=connect_src)
