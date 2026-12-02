"""Where a partition's data comes from: source objects in M queries and native SQL.

    connector, objects = m_sources(partition.expression, queries)
    sql_tables('SELECT * FROM dbo.Sales s JOIN [dim].[Customer] c ON ...')
    # -> ["dbo.Sales", "dim.Customer"]

Parsed from the query text only (no connection to the source), so unusual queries may give
partial results:
- navigation steps: Schema/Item (SQL Server, Fabric), Name (single-database connectors),
  Id/ItemKind "Table" (Lakehouse.Contents)
- native SQL (Value.NativeQuery, [Query="..."], DirectQuery query partitions) parsed with
  sqlglot (T-SQL dialect); CTE names are left out
- references to other queries (shared expressions or other tables' queries) are followed, so a
  table built with Table.Combine({a, b}) gets the sources of a and b
- "Enter data" tables (rows embedded in the query) get connector "Entered data"

source_locations() also says where each object lives (SourceLocation):

    source_locations(partition.expression, queries)
    # -> [SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "DimCustomer", None)]

- server and database: the connector's arguments (Sql.Database, Sql.Databases, PostgreSQL.Database,
  Oracle.Database, Fabric.Warehouse), each a text literal or a reference to a query (parameter or
  shared expression) whose whole value is one; Sql.Databases: its first Name step is the database
- a query that is itself a connector call gives its server and database to the queries navigating it
- native SQL: "db.schema.table" names its own database
- files and web sources (Excel, CSV, JSON over File.Contents / Web.Contents, SharePoint, a bare
  Web.Contents): the path or address
- anything else stays None (never guessed); entered data gives no location
"""

import re
from dataclasses import asdict, dataclass, replace
from typing import Optional

import sqlglot
from sqlglot import exp

NATIVE_SQL = "native SQL query"  # placeholder object when the SQL cannot be parsed

_CONNECTOR = re.compile(
    r"\b(Sql\.Databases?|PostgreSQL\.Database|Lakehouse\.Contents|Fabric\.Warehouse|"
    r"Snowflake\.Databases|Databricks\.Catalogs|Odbc\.\w+|OleDb\.\w+|Oracle\.Database|"
    r"Excel\.Workbook|Csv\.Document|Json\.Document|SharePoint\.\w+|Web\.Contents|"
    r"AzureStorage\.\w+|PowerPlatform\.Dataflows|Dataflows?\.\w+)\s*\("
)
_SCHEMA_ITEM = re.compile(r'Schema\s*=\s*"([^"]+)"\s*,\s*Item\s*=\s*"([^"]+)"')
# Source{[Name="vw_x"]}[Data] - only for connectors whose first navigation level is the object
_NAME_NAVIGATION = re.compile(r'\{\s*\[\s*Name\s*=\s*"([^"]+)"(?:\s*,\s*Kind\s*=\s*"(\w+)")?')
_CONTAINER_KINDS = {"database", "schema"}  # {[Name="db",Kind="Database"]} is not a source object
_NAME_CONNECTORS = {"Sql.Database", "PostgreSQL.Database", "Oracle.Database", "Fabric.Warehouse"}
_LAKEHOUSE_TABLE = re.compile(r'\[\s*Id\s*=\s*"([^"]+)"\s*,\s*ItemKind\s*=\s*"Table"')
# An M text literal: "..." with "" as the escaped quote
_M_STRING = r'"((?:[^"]|"")*)"'
_QUERY_OPTION = re.compile(r"\[\s*Query\s*=\s*" + _M_STRING)
_ENTERED_DATA = re.compile(r"Table\.FromRows\s*\(\s*Json\.Document\s*\(\s*Binary\.Decompress")
_PARAMETER = re.compile(r"meta\s*\[\s*IsParameterQuery\s*=\s*true", re.IGNORECASE)
_M_ESCAPES = {"#(lf)": "\n", "#(cr)": "\r", "#(tab)": "\t", "#(cr,lf)": "\r\n"}
# Connectors whose first two arguments are the server and the database (Sql.Databases: only the
# server; its database is the first Name navigation step)
_SERVER_CONNECTORS = {
    "Sql.Database",
    "Sql.Databases",
    "PostgreSQL.Database",
    "Oracle.Database",
    "Fabric.Warehouse",
}
# Connectors reading a binary: the path is the File.Contents / Web.Contents in the first argument
_FILE_CONNECTORS = {"Excel.Workbook", "Csv.Document", "Json.Document"}
_BINARY_SOURCE = re.compile(r"\b(?:File|Web)\.Contents\s*\(")
# Connectors whose first argument is the path or address
_PATH_CONNECTORS = {"SharePoint.Tables", "SharePoint.Files", "SharePoint.Contents", "Web.Contents"}
# A query whose whole value is a text literal, e.g. a parameter: "srv" meta [IsParameterQuery=true]
_TEXT_QUERY = re.compile(r"\s*" + _M_STRING + r"\s*(?:meta\s*\[.*\])?\s*", re.DOTALL)


@dataclass(frozen=True)
class SourceLocation:
    """
    Where one source object lives; every part but the connector is None when unknown.

    connector: as m_sources() names it ("Sql.Database", "Excel.Workbook", ...)
    server, database: from the connector's arguments (a native query's "db.schema.table" names
        its own database)
    schema, item: the object (table, view; a Lakehouse table's id)
    path: a file's path or a web address (Excel, CSV, JSON, SharePoint, Web.Contents)
    """

    connector: str
    server: Optional[str] = None
    database: Optional[str] = None
    schema: Optional[str] = None
    item: Optional[str] = None
    path: Optional[str] = None

    def to_dict(self) -> dict[str, Optional[str]]:
        """The parts by name (connector, server, database, schema, item, path), None if unknown."""
        return asdict(self)


def m_text(literal: str) -> str:
    """The value of an M text literal's content: "" -> ", #(lf) -> newline, etc."""
    text = literal.replace('""', '"')
    for escape, char in _M_ESCAPES.items():
        text = text.replace(escape, char)
    return text


def _sql_table_parts(sql: str) -> Optional[list[tuple[str, str, str]]]:
    """
    Tables and views a SQL query reads from, as (database, schema, name).

    Returns:
        Parts as written ("" where a name has none), without CTE names, in a stable order (outer
        query first). None if the SQL cannot be parsed.
    """
    try:
        statements = sqlglot.parse(sql, read="tsql")
    except sqlglot.errors.SqlglotError:
        return None
    tables = []
    for statement in statements:
        if statement is None:
            continue
        ctes = {cte.alias_or_name.lower() for cte in statement.find_all(exp.CTE)}
        for table in statement.find_all(exp.Table):
            if not table.name or (not table.db and table.name.lower() in ctes):
                continue
            tables.append((table.catalog, table.db, table.name))
    return list(dict.fromkeys(tables))


def sql_tables(sql: str) -> Optional[list[str]]:
    """
    Tables and views a SQL query reads from.

    Args:
        sql: SQL text (T-SQL dialect; also fine for most ANSI SQL)

    Returns:
        Names as written ("schema.table", "db.schema.table" or "table"), without CTE names,
        in a stable order (outer query first). None if the SQL cannot be parsed.
    """
    tables = _sql_table_parts(sql)
    if tables is None:
        return None
    return list(dict.fromkeys(".".join(part for part in table if part) for table in tables))


def sql_locations(sql: str, connector: str = "SQL query") -> list[SourceLocation]:
    """
    Where the tables a SQL query reads from live, without a server.

    Args:
        sql: SQL text (T-SQL dialect)
        connector: The locations' connector

    Returns:
        One location per table ("db.schema.table" names its database, "schema.table" its
        schema, a bare "table" only the item); one with the connector only when the SQL names
        no table or cannot be parsed.
    """
    tables = _sql_table_parts(sql) or []
    return [
        SourceLocation(connector, database=database or None, schema=schema or None, item=name)
        for database, schema, name in tables
    ] or [SourceLocation(connector)]


def _call_arguments(expression: str, position: int) -> tuple[list[str], int]:
    """
    The arguments of a call whose "(" ends at position, and where the call ends.

    Arguments may themselves contain commas, brackets and strings
    (Source{[Name="db",Kind="Database"]}[Data], Sql.Database("srv", "db")), so they are split
    by tracking nesting and strings, not with a regex.

    Returns:
        (each argument's text as written, the position of the closing bracket or the end of the
        text when the call is not closed)
    """
    arguments, start, depth, in_string = [], position, 0, False
    while position < len(expression):
        char = expression[position]
        if in_string:
            if char == '"':
                if expression[position + 1 : position + 2] == '"':
                    position += 1  # "" = escaped quote
                else:
                    in_string = False
        elif char == '"':
            in_string = True
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            if depth == 0:
                break  # the call ends
            depth -= 1
        elif char == "," and depth == 0:
            arguments.append(expression[start:position])
            start = position + 1
        position += 1
    if arguments or expression[start:position].strip():
        arguments.append(expression[start:position])
    return arguments, position


def _native_query_literals(expression: str) -> list[str]:
    """The SQL text literal of each Value.NativeQuery(<source>, "<sql>", ...) call."""
    literals = []
    for match in re.finditer(r"Value\.NativeQuery\s*\(", expression):
        arguments = _call_arguments(expression, match.end())[0]
        literal = re.match(r"\s*" + _M_STRING, arguments[1]) if len(arguments) > 1 else None
        if literal:
            literals.append(literal.group(1))
    return literals


def _native_sql_literals(expression: str) -> list[str]:
    """The native SQL of an M query: Value.NativeQuery and [Query="..."] text literals."""
    return _native_query_literals(expression) + _QUERY_OPTION.findall(expression)


def _native_sql_objects(expression: str) -> list[str]:
    """Source tables of the native SQL in an M query ([NATIVE_SQL] if it cannot be parsed)."""
    objects = []
    for literal in _native_sql_literals(expression):
        objects += sql_tables(m_text(literal)) or [NATIVE_SQL]
    return objects


def _references(expression: str, queries: dict[str, str]) -> list[str]:
    """Names of other queries an M expression refers to (#"name" or a bare identifier)."""
    found = []
    for name in queries:
        quoted = f'#"{name}"' in expression
        # Not a field access ([Customer]) or a library function (Date.Year(...))
        bare = re.fullmatch(r"[A-Za-z_][\w.]*", name) and re.search(
            rf'(?<![\w."#\[]){re.escape(name)}(?![\w"\].(])', expression
        )
        # A step of this query with the same name (e.g. "Source = ...") is not a reference
        own_step = re.search(
            rf'(?:^|\blet\b|,)\s*(?:#"{re.escape(name)}"|{re.escape(name)})\s*=[^=>]',
            expression,
            re.MULTILINE,
        )
        if (quoted or bare) and not own_step:
            found.append(name)
    return found


def m_sources(
    expression: str, queries: Optional[dict[str, str]] = None, name: str = ""
) -> tuple[str, list[str]]:
    """
    Connector and source objects of an M query.

    Args:
        expression: The M query
        queries: Other queries by name (shared expressions, other tables' queries); their
            sources are included when this query refers to them
        name: This query's own name (never followed as a reference)

    Returns:
        (connector, objects), e.g. ("Sql.Database", ["dbo.DimCustomer"]); connector "M" when
        no known connector is used, "Entered data" for tables typed into Power Query.
    """
    return _m_sources(expression, queries or {}, {name})


def _m_sources(expression: str, queries: dict[str, str], seen: set) -> tuple[str, list[str]]:
    connectors = _CONNECTOR.findall(expression)
    if _ENTERED_DATA.search(expression) and set(connectors) <= {"Json.Document"}:
        return "Entered data", []
    connector = connectors[0] if connectors else ""

    objects = [f"{schema}.{item}" for schema, item in _SCHEMA_ITEM.findall(expression)]
    objects += _LAKEHOUSE_TABLE.findall(expression)
    if not objects and connector in _NAME_CONNECTORS:
        objects = [
            name
            for name, kind in _NAME_NAVIGATION.findall(expression)
            if kind.lower() not in _CONTAINER_KINDS
        ]
    objects += _native_sql_objects(expression)

    for name in _references(expression, queries):
        if name in seen or _PARAMETER.search(queries[name]):
            continue
        seen.add(name)
        ref_connector, ref_objects = _m_sources(queries[name], queries, seen)
        if not connector and ref_connector not in ("M", "Entered data"):
            connector = ref_connector
        objects += ref_objects

    return connector or "M", list(dict.fromkeys(objects))


def source_locations(
    expression: str, queries: Optional[dict[str, str]] = None, name: str = ""
) -> list[SourceLocation]:
    """
    Where each source object of an M query lives.

    Args:
        expression: The M query
        queries: Other queries by name (parameters, shared expressions, other tables' queries):
            text parameters give servers, databases and paths; the sources of other queries this
            query refers to are included, and a query that is a connector call gives its server
            and database to this query's navigation steps
        name: This query's own name (never followed as a reference)

    Returns:
        One location per source object (see SourceLocation), deduplicated in the order found.
        A source whose object is not found (a procedure call, a binary from another step) gives
        one location with what is known of it; entered data and queries without a connector
        give none.
    """
    _, located, bare = _locations(expression, queries or {}, {name})
    return list(dict.fromkeys(located or bare))


def _locations(
    expression: str, queries: dict[str, str], seen: set
) -> tuple[Optional[SourceLocation], list[SourceLocation], list[SourceLocation]]:
    """
    Returns:
        (connection, located, bare): the connection this query's navigation steps start from
        (connector, server and database; None when there is none), the locations found, and
        those to give when nothing is found (connections and files no object was found in).
    """
    if _ENTERED_DATA.search(expression) and set(_CONNECTOR.findall(expression)) <= {
        "Json.Document"
    }:
        return None, [], []

    located, bare, connections = [], [], []
    for connector, arguments, end in _connector_calls(expression):
        first, second = (arguments + [None, None])[:2]
        if connector in _FILE_CONNECTORS:
            binary = _BINARY_SOURCE.search(first or "")
            if binary:
                inner = _call_arguments(first, binary.end())[0]
                path = _text_value(inner[0] if inner else None, queries)
                located.append(SourceLocation(connector, path=path))
            else:  # the binary comes from another step or a folder's [Content]
                bare.append(SourceLocation(connector))
        elif connector in _PATH_CONNECTORS:
            located.append(SourceLocation(connector, path=_text_value(first, queries)))
        elif connector == "Sql.Databases":
            server = _text_value(first, queries)
            connections.append(SourceLocation(connector, server, _database_step(expression, end)))
        elif connector in _SERVER_CONNECTORS:
            server, database = _text_value(first, queries), _text_value(second, queries)
            connections.append(SourceLocation(connector, server, database))
        else:
            connections.append(SourceLocation(connector))

    referenced = []
    for reference in _references(expression, queries):
        if reference in seen or _PARAMETER.search(queries[reference]):
            continue
        seen.add(reference)
        referenced.append(_locations(queries[reference], queries, seen))

    # No connector of its own: the navigation starts from a query that has one (src{[...]})
    connection, adopted = (connections[0] if connections else None), None
    if connection is None:
        adopted = next((i for i, found in enumerate(referenced) if found[0]), None)
        if adopted is not None:
            connection = referenced[adopted][0]
            if connection.connector == "Sql.Databases" and connection.database is None:
                connection = replace(connection, database=_database_step(expression))

    objects = [(None, schema, item) for schema, item in _SCHEMA_ITEM.findall(expression)]
    objects += [(None, None, item) for item in _LAKEHOUSE_TABLE.findall(expression)]
    if not objects and connection and connection.connector in _NAME_CONNECTORS:
        objects = [
            (None, None, item)
            for item, kind in _NAME_NAVIGATION.findall(expression)
            if kind.lower() not in _CONTAINER_KINDS
        ]
    for literal in _native_sql_literals(expression):
        objects += [
            (database or None, schema or None, item)
            for database, schema, item in _sql_table_parts(m_text(literal)) or []
        ]
    base = connection or SourceLocation("M")
    located += [
        replace(base, database=database or base.database, schema=schema, item=item)
        for database, schema, item in objects
    ]
    if connection and not objects:
        bare.append(connection)
    bare += connections[1:]

    for index, (ref_connection, ref_located, ref_bare) in enumerate(referenced):
        located += ref_located
        # The connection this query navigates is not a source of its own
        bare += [b for b in ref_bare if index != adopted or b != ref_connection]
    return connection, located, bare


def _connector_calls(expression: str) -> list[tuple[str, list[str], int]]:
    """
    Each connector call as (connector, arguments, where the call ends).

    A connector in another's arguments (Excel.Workbook(Web.Contents(...))) belongs to that
    call; the Json.Document of entered data is left out.
    """
    calls, end = [], 0
    for match in _CONNECTOR.finditer(expression):
        if match.start() < end:
            continue
        arguments, end = _call_arguments(expression, match.end())
        connector = match.group(1)
        if connector == "Json.Document" and re.match(
            r"\s*Binary\.Decompress", arguments[0] if arguments else ""
        ):
            continue
        calls.append((connector, arguments, end))
    return calls


def _database_step(expression: str, start: int = 0) -> Optional[str]:
    """The first {[Name="..."]} step from start with Kind "Database" or none (Sql.Databases)."""
    for match in _NAME_NAVIGATION.finditer(expression, start):
        if (match.group(2) or "").lower() in ("", "database"):
            return match.group(1)
    return None


def _text_value(argument: Optional[str], queries: dict[str, str]) -> Optional[str]:
    """
    The text an argument holds: a text literal, or a reference (bare or #"...") to a query whose
    whole value is a text literal, with or without meta [...]. None for anything else.
    """
    argument = (argument or "").strip()
    literal = re.fullmatch(_M_STRING, argument)
    if literal:
        return m_text(literal.group(1))
    quoted = re.fullmatch("#" + _M_STRING, argument)
    if quoted:
        reference = quoted.group(1).replace('""', '"')
    elif re.fullmatch(r"[A-Za-z_][\w.]*", argument):
        reference = argument
    else:
        return None
    value = _TEXT_QUERY.fullmatch(queries.get(reference, ""))
    return m_text(value.group(1)) if value else None
