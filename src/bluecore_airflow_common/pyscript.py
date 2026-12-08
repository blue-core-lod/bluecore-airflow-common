"""The Content-Security-Policy for plugin pages that run PyScript

``bluecore/_pyscript.html`` pins ``core.js`` and ``core.css`` with Subresource
Integrity. Everything they load after that (PyScript's own chunks, Pyodide,
packages from PyPI) has no hash, so a page that includes the template should
also send this policy to limit where those can come from::

    from bluecore_airflow_common import pyscript

    name, value = pyscript.csp()
    response.headers[name] = value

The policy is the one in ``docs/integration-contracts.md``, which was checked
in a browser with RDFLib running in a worker. It is built for the release the
template pins, so bumping PyScript with ``scripts/pyscript_sri.py`` moves the
policy too.
"""

import re

from bluecore_airflow_common import TEMPLATES_DIR

PYSCRIPT_TEMPLATE = TEMPLATES_DIR / "bluecore" / "_pyscript.html"

CSP_HEADER = "Content-Security-Policy"
CSP_REPORT_ONLY_HEADER = "Content-Security-Policy-Report-Only"

PYSCRIPT_RELEASES = "https://pyscript.net/releases"
PYODIDE = "https://cdn.jsdelivr.net/pyodide/"
PYPI = ("https://pypi.org", "https://files.pythonhosted.org")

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


def policy(version: str = PYSCRIPT_VERSION) -> str:
    """The Content-Security-Policy value for a page that runs PyScript ``version``

    Two sources look loose but can't be dropped (see the contract doc):
    ``'unsafe-eval'``, because PyScript builds its hooks with ``new Function``
    before any Python runs, and ``blob:`` in ``connect-src``, because a worker
    is fetched from a ``blob:`` URL.
    """
    release = f"{PYSCRIPT_RELEASES}/{version}/"
    directives = {
        "script-src": [
            "'self'",
            release,
            PYODIDE,
            "'wasm-unsafe-eval'",
            "'unsafe-eval'",
        ],
        "style-src": ["'self'", release],
        "connect-src": ["'self'", "blob:", PYODIDE, *PYPI],
        "worker-src": ["'self'", "blob:"],
        "object-src": ["'none'"],
        "base-uri": ["'none'"],
    }
    return "; ".join(
        f"{name} {' '.join(sources)}" for name, sources in directives.items()
    )


def csp(report_only: bool = True) -> tuple[str, str]:
    """The header name and value to send with a page that runs PyScript

    Report-only by default: the Airflow UI and other plugins share the origin,
    so run the policy report-only on bluecore-stack before enforcing it.
    """
    name = CSP_REPORT_ONLY_HEADER if report_only else CSP_HEADER
    return name, policy()
