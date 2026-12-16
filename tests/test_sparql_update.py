import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from rdflib.plugins.sparql.sparql import Update

from bluecore_airflow_common.integration import errors
from bluecore_airflow_common.integration.sparql_update import (
    QueryRejected,
    check_query,
)

BF = "PREFIX bf: <http://id.loc.gov/ontologies/bibframe/> "

DELETE_NOTES = """
PREFIX bf: <http://id.loc.gov/ontologies/bibframe/>
DELETE { ?resource bf:note ?note . ?note ?p ?o }
WHERE  { ?resource bf:note ?note . ?note ?p ?o }
"""

# The two tables below are the bluecore-workflows bulk_update DAG's own
# (tests/tasks/test_bulk_update.py), case for case and message for message, so
# a difference between the two copies of check_query fails here. Keep them in
# step with the DAG until it imports check_query from this package.
ACCEPTED = [
    DELETE_NOTES,
    BF + "DELETE WHERE { ?s bf:note ?n }",
    BF + "INSERT { ?resource bf:note 'x' } WHERE { ?resource a bf:Work }",
    "INSERT DATA { <https://bcld.info/works/1> <http://id.loc.gov/ontologies/bibframe/note> 'a' }",
    "DELETE DATA { <https://bcld.info/works/1> <http://id.loc.gov/ontologies/bibframe/note> 'a' }",
]

REJECTED = [
    ("", "Missing SPARQL update query"),
    ("   ", "Missing SPARQL update query"),
    ("DELETE WHERE { ?s ?p", "Could not parse SPARQL update"),
    ("SELECT * WHERE { ?s ?p ?o }", "Could not parse SPARQL update"),
    ("DROP ALL", "Drop is not allowed"),
    ("DROP GRAPH <http://example.com/g>", "Drop is not allowed"),
    ("CLEAR DEFAULT", "Clear is not allowed"),
    ("LOAD <http://example.com/data.ttl>", "Load is not allowed"),
    ("ADD DEFAULT TO GRAPH <http://example.com/g>", "Add is not allowed"),
    ("MOVE DEFAULT TO GRAPH <http://example.com/g>", "Move is not allowed"),
    ("COPY DEFAULT TO GRAPH <http://example.com/g>", "Copy is not allowed"),
    ("CREATE GRAPH <http://example.com/g>", "Create is not allowed"),
    (
        "WITH <http://example.com/g> DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }",
        "WITH is not allowed",
    ),
    (
        "DELETE { GRAPH <http://example.com/g> { ?s ?p ?o } } WHERE { ?s ?p ?o }",
        "GRAPH",
    ),
    (
        "DELETE { ?s ?p ?o } WHERE { GRAPH <http://example.com/g> { ?s ?p ?o } }",
        "GRAPH",
    ),
    (
        "INSERT DATA { GRAPH <http://example.com/g> { <http://x> <http://y> 'z' } }",
        "GRAPH",
    ),
    # rdflib leaves the pattern inside EXISTS untranslated, so GRAPH shows up
    # there as GraphGraphPattern instead of Graph.
    (
        (
            "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o "
            "FILTER NOT EXISTS { GRAPH <http://example.com/g> { ?s ?p ?o } } }"
        ),
        "GRAPH",
    ),
    (
        (
            "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o "
            "FILTER NOT EXISTS { GRAPH ?g { ?s ?p ?o } } }"
        ),
        "GRAPH",
    ),
    (
        (
            "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o "
            "FILTER EXISTS { GRAPH <http://example.com/g> { ?s ?p ?o } } }"
        ),
        "GRAPH",
    ),
    (
        BF + "INSERT { ?resource bf:note 'x' } "
        "WHERE { SERVICE <http://example.com/sparql> { ?resource ?p ?o } }",
        "SERVICE",
    ),
    (
        (
            "PREFIX ex: <http://example.org/> "
            "INSERT { ?resource ex:injected ?v } "
            "USING <http://example.com/side.ttl> "
            "WHERE { ?resource ex:injected ?v }"
        ),
        "USING is not allowed",
    ),
    (
        "INSERT { ?s <http://x/> 1 } USING NAMED <http://example.com/g> WHERE { ?s ?p ?o }",
        "USING is not allowed",
    ),
    ("INSERT DATA { <http://x> <http://y> 'z' }; DROP ALL", "Drop is not allowed"),
]


@pytest.mark.parametrize("query", ACCEPTED)
def test_check_query_allows_update_forms(query):
    """Each update form a bulk update can use is accepted, and the prepared
    update comes back for the caller to reuse."""
    assert isinstance(check_query(query), Update)


@pytest.mark.parametrize(("query", "message"), REJECTED)
def test_check_query_rejects(query, message):
    """Each form the DAG refuses is refused here, with the DAG's message."""
    with pytest.raises(QueryRejected, match=message):
        check_query(query)


@pytest.mark.parametrize(
    ("query", "message"),
    [
        ("drop all", "Drop is not allowed"),
        ("# just a comment\nDrOp AlL", "Drop is not allowed"),
        (
            (
                "DELETE { ?s ?p ?o } WHERE {\n  # a comment\n"
                "  graph <http://example.com/g> { ?s ?p ?o } }"
            ),
            "GRAPH",
        ),
        (
            "insert { ?r <http://x/> 1 } where { service <http://e/> { ?r ?p ?o } }",
            "SERVICE",
        ),
    ],
)
def test_check_query_is_not_fooled_by_casing_or_comments(query, message):
    """The check reads the parsed algebra, so lower case, mixed case and
    comments make no difference to what is refused."""
    with pytest.raises(QueryRejected, match=message):
        check_query(query)


def test_check_query_ignores_forbidden_words_in_comments_and_literals():
    """A forbidden keyword that is only a comment or a string value is not an
    operation, so the update is accepted."""
    query = (
        "# DROP ALL, SERVICE, GRAPH\n"
        "INSERT DATA { <http://x> <http://y> 'DROP GRAPH <http://g> SERVICE' }"
    )

    assert check_query(query) is not None


def test_check_query_accepts_several_operations():
    """A request can hold several operations separated by ';', as SPARQL
    allows and the DAG accepts, and each one is kept."""
    prepared = check_query(
        BF + "DELETE WHERE { ?resource bf:note ?n } ; "
        "INSERT DATA { <https://bcld.info/works/1> bf:note 'new' }"
    )

    assert [operation.name for operation in prepared.algebra] == [
        "DeleteWhere",
        "InsertData",
    ]


def test_check_query_checks_every_operation():
    """A forbidden operation after allowed ones is still refused."""
    query = (
        "INSERT DATA { <http://x> <http://y> 'z' } ; "
        "DELETE DATA { <http://x> <http://y> 'z' } ; "
        "INSERT { ?s <http://x/> 1 } WHERE { SERVICE <http://e/> { ?s ?p ?o } }"
    )

    with pytest.raises(QueryRejected, match="SERVICE"):
        check_query(query)


def test_parse_error_is_cut_short():
    """rdflib's parse error quotes the query, so a long query can't make the
    message, and the 422 body, arbitrarily large."""
    query = "DELETE WHERE { " + "?s <http://example.com/p> ?o . " * 500 + "!!!"

    with pytest.raises(QueryRejected) as caught:
        check_query(query)

    assert str(caught.value).startswith("Could not parse SPARQL update: ")
    assert len(str(caught.value)) <= len("Could not parse SPARQL update: ") + 300


def test_parse_error_keeps_the_rdflib_error_as_its_cause():
    """The full rdflib error stays on the exception for logging."""
    with pytest.raises(QueryRejected) as caught:
        check_query("DELETE WHERE { ?s ?p")

    assert caught.value.__cause__ is not None


def test_query_rejected_is_invalid_input():
    """It's an InvalidInput, so plugins that already handle refused input
    handle a refused query too."""
    assert issubclass(QueryRejected, errors.InvalidInput)
    assert QueryRejected.status_code == 422
    assert QueryRejected.code == "query_rejected"


@pytest.fixture
def client() -> TestClient:
    app = FastAPI()
    errors.install_error_handler(app)

    @app.post("/check")
    def check(query: str):
        check_query(query)
        return {"ok": True}

    return TestClient(app)


def test_handler_returns_the_reason(client):
    """Through the shared error handler a refused query is a 422 whose message
    says why, so the user can fix the query."""
    response = client.post("/check", params={"query": "DROP ALL"})

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "query_rejected"
    assert error["message"].startswith("Drop is not allowed in a bulk update")
    assert error["upstream_status"] is None
    assert error["request_id"] == response.headers[errors.REQUEST_ID_HEADER]


def test_handler_passes_an_accepted_query(client):
    response = client.post("/check", params={"query": DELETE_NOTES})

    assert response.status_code == 200
