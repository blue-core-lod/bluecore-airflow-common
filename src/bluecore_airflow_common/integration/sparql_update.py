"""Check a SPARQL UPDATE before it's sent to the bulk_update DAG

The bulk_update DAG in bluecore-workflows runs one SPARQL UPDATE against each
resource in a CSV of Blue Core URIs, one resource's graph at a time.
``check_query`` refuses the update forms that mean nothing against a single
stored resource, or that would reach outside it, so a plugin can turn a bad
query away before it triggers a run.

The rules and messages are copied from the DAG's own check
(``ils_middleware/tasks/bulk_update.py``), so a query is accepted or refused the
same way whichever side checks it. The DAG checks again when it runs: this is
early feedback, not the only gate.

A request can hold several operations separated by ``;``, as SPARQL allows and
the DAG accepts. Every one of them is checked.
"""

from rdflib.plugins.sparql import prepareUpdate
from rdflib.plugins.sparql.sparql import Update

from bluecore_airflow_common.integration.errors import InvalidInput

# The SPARQL update forms we allow. Everything else in the grammar either
# targets a named graph (ADD, MOVE, COPY, CREATE, DROP, CLEAR) or pulls in data
# from elsewhere (LOAD), neither of which means anything when the graph is a
# single stored resource -- but rdflib will happily execute them.
ALLOWED_OPERATIONS = frozenset({"Modify", "DeleteWhere", "InsertData", "DeleteData"})

# Algebra nodes that reach outside the resource's own graph, by the names rdflib
# gives them once a query is parsed: "ServiceGraphPattern" is a SERVICE clause,
# "Graph" is a GRAPH clause. rdflib leaves the pattern inside FILTER EXISTS and
# FILTER NOT EXISTS untranslated, so a GRAPH clause there is still a
# "GraphGraphPattern". SERVICE really does go to the network, once per
# resource in the run. GRAPH can't (rdflib raises on it, since a single Graph
# isn't a dataset), but it's refused here so the query is turned away once
# instead of failing every resource.
FORBIDDEN_NODES = frozenset({"Graph", "GraphGraphPattern", "ServiceGraphPattern"})

# rdflib's parse errors quote the query back, so they're cut short.
_PARSE_ERROR_LIMIT = 300


class QueryRejected(InvalidInput):
    """A SPARQL UPDATE that can't be used in a bulk update

    Other integration errors return a fixed message. This one returns the
    reason, because it's about the caller's own query and they need it to fix
    the query. Every reason is fixed text from this module, apart from rdflib's
    parse error, which quotes only the caller's query and is cut short.
    """

    code = "query_rejected"
    message = "The SPARQL update can't be used in a bulk update"

    def public_message(self) -> str:
        return str(self)


def check_query(query: str) -> Update:
    """Parse a SPARQL UPDATE and refuse the forms that can't run against a
    single stored resource. Returns the prepared update.

    The check walks the parsed algebra rather than matching on the query text,
    so it can't be talked around with comments, casing or whitespace.
    """
    if not query or not query.strip():
        raise QueryRejected("Missing SPARQL update query")

    try:
        prepared = prepareUpdate(query)
    except Exception as error:
        reason = str(error)[:_PARSE_ERROR_LIMIT]
        raise QueryRejected(f"Could not parse SPARQL update: {reason}") from error

    for operation in prepared.algebra:
        if operation.name not in ALLOWED_OPERATIONS:
            raise QueryRejected(
                f"{operation.name} is not allowed in a bulk update: use "
                "INSERT/DELETE ... WHERE, DELETE WHERE, INSERT DATA or DELETE DATA"
            )
        # dict.get, not operation.get: rdflib's CompValue.get returns the key
        # itself for a key it doesn't have.
        if dict.get(operation, "withClause") is not None:
            raise QueryRejected(
                "WITH is not allowed in a bulk update: the update always applies "
                "to the resource being updated"
            )
        # USING names the graph the WHERE clause reads from, and rdflib honours
        # it by fetching that IRI (an http URL or a local file), evaluating the
        # WHERE against those triples and inserting the result into the
        # resource. It's a key on the operation rather than a node in the WHERE
        # clause, so _check_no_named_graphs doesn't see it.
        if dict.get(operation, "using") is not None:
            raise QueryRejected(
                "USING is not allowed in a bulk update: the update reads and "
                "writes the resource's own triples, not another graph"
            )
        _check_no_named_graphs(operation)

    return prepared


def _check_no_named_graphs(node, seen: set[int] | None = None) -> None:
    """Raise if any part of an operation names a graph or a remote service.

    A GRAPH clause gets past the operation-name check (`DELETE { GRAPH <g> {
    ?s ?p ?o } } WHERE { ... }` is still a Modify), so the quads it produces
    and the Graph nodes in its WHERE clause have to be found by walking.
    """
    if seen is None:
        seen = set()
    if id(node) in seen:
        return
    seen.add(id(node))

    if getattr(node, "name", None) in FORBIDDEN_NODES:
        raise QueryRejected(
            "GRAPH and SERVICE are not allowed in a bulk update: the update "
            "applies to the resource's own triples"
        )

    if isinstance(node, dict):
        for key, value in node.items():
            # quads maps a graph URI to triples, so anything in it came from a
            # GRAPH clause.
            if key == "quads" and value:
                raise QueryRejected(
                    "GRAPH is not allowed in a bulk update: the update applies "
                    "to the resource's own triples"
                )
            _check_no_named_graphs(value, seen)
    elif isinstance(node, (list, tuple, set)):
        for value in node:
            _check_no_named_graphs(value, seen)
