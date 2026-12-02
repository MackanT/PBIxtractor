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

- server and database: the connector's arguments, each a text literal or a reference to a query
  (parameter or shared expression) whose whole value is one: Sql.Database and PostgreSQL.Database
  (server, database), Oracle.Database (server; its second argument is options), Sql.Databases
  (server; its database is the first Name step on it); Fabric.Warehouse names neither
- each navigation step and native query belongs to the connection of the step or query it is
  applied to (x{[...]} -> the step or query x, followed through plain references); when that
  cannot be told and the query and its references hold several connections, the object's server
  and database stay None
- native SQL: "db.schema.table" names its own database; temporary tables (#t, ##t, @t) are left out
- files and web sources (Excel, CSV, JSON over File.Contents / Web.Contents, SharePoint, a bare
  Web.Contents): the path or address (Web.Contents: the url joined with its RelativePath)
- comments (// and /* */) are skipped
- nothing is dropped: a connection no object was found for is listed with what is known
- anything else stays None (never guessed); entered data gives no location
"""

import re
from dataclasses import asdict, dataclass, replace
from functools import lru_cache
from typing import NamedTuple, Optional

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
_NATIVE_QUERY = re.compile(r"Value\.NativeQuery\s*\(")
_ENTERED_DATA = re.compile(r"Table\.FromRows\s*\(\s*Json\.Document\s*\(\s*Binary\.Decompress")
_PARAMETER = re.compile(r"meta\s*\[\s*IsParameterQuery\s*=\s*true", re.IGNORECASE)
_M_ESCAPES = {"#(lf)": "\n", "#(cr)": "\r", "#(tab)": "\t", "#(cr,lf)": "\r\n"}
# Connectors whose first two arguments are the server and the database
_SERVER_DATABASE_CONNECTORS = {"Sql.Database", "PostgreSQL.Database"}
# Connectors whose first argument is the server and none the database: Sql.Databases (its
# database is the first Name step on it), Oracle.Database (its second argument is options).
# Fabric.Warehouse([options]) names neither: its steps navigate by workspace and warehouse id.
_SERVER_CONNECTORS = {"Sql.Databases", "Oracle.Database"}
# Connectors reading a binary: the path is the File.Contents / Web.Contents in the first argument
_FILE_CONNECTORS = {"Excel.Workbook", "Csv.Document", "Json.Document"}
_BINARY_SOURCE = re.compile(r"\b(File|Web)\.Contents\s*\(")
# Connectors whose first argument is the path or address
_PATH_CONNECTORS = {"SharePoint.Tables", "SharePoint.Files", "SharePoint.Contents", "Web.Contents"}
# A query whose whole value is a text literal, e.g. a parameter: "srv" meta [IsParameterQuery=true]
_TEXT_QUERY = re.compile(r"\s*" + _M_STRING + r"\s*(?:meta\s*\[.*\])?\s*", re.DOTALL)
# A string or a comment; a string comes first, so "https://..." holds no comment
_STRING_OR_COMMENT = re.compile(r'"(?:[^"]|"")*"?|//[^\r\n]*|/\*.*?(?:\*/|\Z)', re.DOTALL)
# What the step parser needs: strings (#"name" too), names, brackets and commas
_TOKENS = re.compile(r'#?"(?:[^"]|"")*"?|[^\W\d][\w.]*|[()\[\]{},]')
# A name (bare, or #"...") at the start of an expression or a step
_NAME = re.compile(r'\s*(?:#"((?:[^"]|"")*)"|([^\W\d][\w.]*))')
_STEP = re.compile(_NAME.pattern + r"\s*=")
_WORD = re.compile(r"[^\W\d][\w.]*")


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


def _is_temporary(table: exp.Table) -> bool:
    """A temporary table (#t, ##t) or a table variable (@t): no table of the source."""
    name = table.this
    if isinstance(name, exp.Parameter):
        return True
    arguments = getattr(name, "args", {})
    return bool(arguments.get("temporary") or arguments.get("global_"))


def _sql_table_parts(sql: str, temporary: bool = True) -> Optional[list[tuple[str, str, str]]]:
    """
    Tables and views a SQL query reads from, as (database, schema, name).

    Args:
        sql: SQL text (T-SQL dialect)
        temporary: Whether temporary tables (#t, ##t) and table variables (@t) count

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
            if not temporary and _is_temporary(table):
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
        schema, a bare "table" only the item; temporary tables #t, ##t and table variables @t
        give none); one with the connector only when the SQL names no table or cannot be
        parsed.
    """
    tables = _sql_table_parts(sql, temporary=False) or []
    return [
        SourceLocation(connector, database=database or None, schema=schema or None, item=name)
        for database, schema, name in tables
    ] or [SourceLocation(connector)]


@lru_cache(maxsize=256)
def _without_comments(text: str) -> str:
    """
    M text with its comments (// to the end of the line, /* ... */) blanked out.

    Args:
        text: M text

    Returns:
        The text with each comment's characters but its line breaks turned into spaces, so it
        is as long as the text and positions found in it hold in the text. Strings ("...",
        #"...") are kept as written: "https://..." holds no comment.
    """
    return _STRING_OR_COMMENT.sub(
        lambda match: (
            match.group()
            if match.group().startswith('"')
            else re.sub(r"[^\r\n]", " ", match.group())
        ),
        text,
    )


def _call_arguments(expression: str, position: int) -> tuple[list[str], int]:
    """
    The arguments of a call (or the fields of a record) whose bracket ends at position.

    Arguments may themselves contain commas, brackets, strings and comments
    (Source{[Name="db",Kind="Database"]}[Data], Sql.Database("srv", "db") // a "note"), so they
    are split by tracking nesting and strings, with comments blanked out, not with a regex.

    Args:
        expression: The M text holding the call
        position: Where the arguments begin, just after the opening bracket

    Returns:
        (each argument's text as written, comments blanked out; the position of the closing
        bracket, or the end of the text when the call is not closed)
    """
    code = _without_comments(expression)
    arguments, start, depth, in_string = [], position, 0, False
    while position < len(code):
        char = code[position]
        if in_string:
            if char == '"':
                if code[position + 1 : position + 2] == '"':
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
            arguments.append(code[start:position])
            start = position + 1
        position += 1
    if arguments or code[start:position].strip():
        arguments.append(code[start:position])
    return arguments, position


def _native_query_literals(expression: str) -> list[str]:
    """The SQL text literal of each Value.NativeQuery(<source>, "<sql>", ...) call."""
    literals = []
    for match in _NATIVE_QUERY.finditer(expression):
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
            and database to the navigation steps applied to it
        name: This query's own name (never followed as a reference)

    Returns:
        One location per source object (see SourceLocation), deduplicated in the order found:
        files and objects first, then each connection no object was found for (a procedure call,
        SQL that cannot be parsed), with what is known of it, even when other sources of the
        query are located. An object is on the connection of the step or query its navigation
        step or native query is applied to (followed through plain references); when that
        cannot be told and the query and its references hold several connections, its server
        and database are None. A file reader over a binary from another step (Excel.Workbook of
        a SharePoint.Files row's [Content]) is listed only when nothing else is: that binary's
        own source is. Entered data and queries without a connector give none.
    """
    return _locations(expression, queries or {}, name)


@dataclass
class _Call:
    """A connector call in a query: what it reads and where it stands."""

    kind: str  # "connection", "file" (a path or address) or "reader" (of another step's binary)
    location: SourceLocation  # its connector, server and database, or its path
    start: int  # where the connector's name begins
    end: int  # its closing bracket


class _Target(NamedTuple):
    """What an expression a navigation step is applied to stands for (_Locator.resolve)."""

    call: _Call  # the connector call it starts from
    database: Optional[str] = None  # the database step on it (Sql.Databases)
    table: bool = False  # past an object's step: a table (or row), no longer the connection


class _Query:
    """One M query, comments blanked out: its steps, brackets, strings and connector calls."""

    def __init__(self, expression: str, queries: dict[str, str]):
        self.code = code = _without_comments(expression)
        self.entered = bool(_ENTERED_DATA.search(code)) and set(_CONNECTOR.findall(code)) <= {
            "Json.Document"
        }
        self.openers: dict[int, int] = {}  # closing bracket -> its opening bracket
        self.closers: dict[int, int] = {}  # opening bracket -> its closing bracket
        self.strings: dict[int, int] = {}  # end of a string (or #"name") -> its start
        self.steps: dict[str, tuple[int, int]] = {}  # let step -> (start, end) of its value
        self.result = (0, len(code))  # the expression after "in" (all of it: no let)
        self._parse()
        self.calls = (
            [] if self.entered else [_call(*found, queries) for found in _connector_calls(code)]
        )
        self.call_at = {call.start: call for call in self.calls}
        self.references: Optional[list[str]] = None  # filled by _Locator.reachable

    def _parse(self) -> None:
        """Find the brackets, strings and, in a let expression, the steps and the result."""
        code = self.code
        let = re.match(r"\s*let\b", code)
        stack, nested, step = [], 0, let.end() if let else None
        for token in _TOKENS.finditer(code):
            text, start = token.group(), token.start()
            if text[0] in '#"':
                self.strings[token.end()] = start
            elif text in ("(", "[", "{"):
                stack.append(start)
            elif text in (")", "]", "}"):
                if stack:
                    opener = stack.pop()
                    self.openers[start], self.closers[opener] = opener, start
            elif step is None or stack or start < step:
                continue
            elif text == "let":  # a let inside a step
                nested += 1
            elif text == "in" and nested:
                nested -= 1
            elif (text == "," and not nested) or text == "in":
                name = _STEP.match(code, step, start)
                if name:
                    self.steps[_name_of(name)] = (name.end(), start)
                step = token.end()
                if text == "in":
                    self.result, step = (token.end(), len(code)), None


def _name_of(match: re.Match) -> str:
    """The name a _NAME / _STEP match holds (#"..." unescaped)."""
    return match.group(2) or match.group(1).replace('""', '"')


def _call(
    connector: str, arguments: list[str], start: int, end: int, queries: dict[str, str]
) -> _Call:
    """What one connector call reads: its server and database, or its path (see SourceLocation)."""
    first, second = (arguments + [None, None])[:2]
    if connector in _FILE_CONNECTORS:
        binary = _BINARY_SOURCE.search(first or "")
        if not binary:  # the binary comes from another step or a folder's [Content]
            return _Call("reader", SourceLocation(connector), start, end)
        inner = _call_arguments(first, binary.end())[0]
        if binary.group(1) == "Web":
            path = _web_path(inner, queries)
        else:
            path = _text_value(inner[0] if inner else None, queries)
        return _Call("file", SourceLocation(connector, path=path), start, end)
    if connector == "Web.Contents":
        return _Call(
            "file", SourceLocation(connector, path=_web_path(arguments, queries)), start, end
        )
    if connector in _PATH_CONNECTORS:
        return _Call(
            "file", SourceLocation(connector, path=_text_value(first, queries)), start, end
        )
    location = SourceLocation(connector)
    if connector in _SERVER_DATABASE_CONNECTORS | _SERVER_CONNECTORS:
        location = replace(location, server=_text_value(first, queries))
    if connector in _SERVER_DATABASE_CONNECTORS:
        location = replace(location, database=_text_value(second, queries))
    return _Call("connection", location, start, end)


class _Locator:
    """Resolves which connection each navigation step of a query and its references is on."""

    def __init__(self, queries: dict[str, str], name: str):
        self.queries = {key: value for key, value in queries.items() if key != name}
        self._parsed: dict[str, Optional[_Query]] = {}
        self._reachable: dict[_Query, list[_Query]] = {}
        self._objects: dict[_Query, list[tuple[SourceLocation, Optional[SourceLocation]]]] = {}

    def parse(self, expression: str) -> _Query:
        """Parse a query and give each Sql.Databases call the first database step on it."""
        query = _Query(expression, self.queries)
        for match in _NAME_NAVIGATION.finditer(query.code):
            if (match.group(2) or "").lower() not in ("", "database"):
                continue
            target = self.navigated(query, match.start(), local=True)
            if target and target.database is None and not target.table:
                call = target.call
                if call.location.connector == "Sql.Databases" and call.location.database is None:
                    call.location = replace(call.location, database=match.group(1))
        return query

    def query(self, name: str) -> Optional[_Query]:
        """The query called name; None for a parameter, an unknown name or this query itself."""
        if name not in self._parsed:
            expression = self.queries.get(name)
            parameter = expression is None or _PARAMETER.search(expression)
            self._parsed[name] = None if parameter else self.parse(expression)
        return self._parsed[name]

    def reachable(self, query: _Query) -> list[_Query]:
        """The query and every query it refers to, directly or through others, each once."""
        if query not in self._reachable:
            found, pending = [], [query]
            while pending:
                current = pending.pop()
                if current in found:
                    continue
                found.append(current)
                if current.references is None:
                    current.references = (
                        [] if current.entered else _references(current.code, self.queries)
                    )
                others = [self.query(name) for name in current.references]
                pending += reversed([other for other in others if other is not None])
            self._reachable[query] = found
        return self._reachable[query]

    def navigated(self, query: _Query, brace: int, local: bool = False) -> Optional[_Target]:
        """What the {...} accessor at brace is applied to (see resolve), None when unknown."""
        start = _chain_start(query, brace)
        return None if start is None else self.resolve(query, start, brace, set(), local)

    def resolve(
        self, query: _Query, start: int, end: int, visited: set, local: bool = False
    ) -> Optional[_Target]:
        """
        The connector call an expression stands for, when it is a plain reference.

        Args:
            query: The query holding the expression
            start, end: Where the expression is in query.code
            visited: Steps and queries already followed (a cycle gives None)
            local: Follow this query's steps only, not other queries

        Returns:
            The target when the expression is a connector call or a name (a step of the query,
            or another query) standing for one, each followed by {...} / [...] accessors only:
            its database is the first database Name step on a Sql.Databases call; past a
            Schema/Item, Lakehouse table or object Name step it is a table. None when the
            expression is anything else.
        """
        code = query.code
        name = _NAME.match(code, start, end)
        if not name:
            return None
        position = _skip_space(code, name.end(), end)
        if position < end and code[position] == "(":
            call = query.call_at.get(name.start(2)) if name.group(2) else None
            if call is None:
                return None
            target, position = _Target(call), call.end + 1
        else:
            target = self._resolve_name(query, _name_of(name), visited, local)
        while target:
            position = _skip_space(code, position, end)
            if position >= end:
                return target
            if code[position] == "?":  # optional access: x{...}?
                position += 1
                continue
            close = query.closers.get(position)
            if code[position] not in "{[" or close is None or close >= end:
                return None
            if code[position] == "{" and not target.table:
                target = _step_on(target, code[position : close + 1])
            position = close + 1
        return None

    def _resolve_name(
        self, query: _Query, name: str, visited: set, local: bool
    ) -> Optional[_Target]:
        """resolve() for a name: a step of the query, else another query's result."""
        if name in query.steps:
            if (query, name) in visited:
                return None
            visited.add((query, name))
            return self.resolve(query, *query.steps[name], visited, local)
        other = None if local else self.query(name)
        if other is None or (other, None) in visited:
            return None
        visited.add((other, None))
        return self.resolve(other, *other.result, visited)

    def objects(self, query: _Query) -> list[tuple[SourceLocation, Optional[SourceLocation]]]:
        """
        The source objects a query names (navigation steps, native SQL).

        Args:
            query: The query

        Returns:
            (location, connection) per object in the order Schema/Item, Lakehouse Id, Name,
            native SQL; connection is the location of the connector call it is placed on (None
            when that cannot be told).
        """
        if query in self._objects:
            return self._objects[query]
        found = self._objects[query] = []
        if query.entered:
            return found
        fallback = self._fallback(query)

        def place(target, database, schema, item):
            if target and target.table:
                return  # a step on a table (a row lookup), not on the connection
            if target:
                base = connection = target.call.location
                database = database or target.database
            else:
                base, connection = fallback
            database = database or base.database
            location = replace(base, database=database, schema=schema, item=item)
            found.append((location, connection))

        code = query.code
        for match in _SCHEMA_ITEM.finditer(code):
            target = self._navigation(query, match.start())
            place(target, None, match.group(1), match.group(2))
        for match in _LAKEHOUSE_TABLE.finditer(code):
            place(self._navigation(query, match.start() + 1), None, None, match.group(1))
        for match in _NAME_NAVIGATION.finditer(code):
            if (match.group(2) or "").lower() in _CONTAINER_KINDS:
                continue
            target = self.navigated(query, match.start())
            if (target.call.location if target else fallback[0]).connector in _NAME_CONNECTORS:
                place(target, None, None, match.group(1))
        for target, literal in self._native_queries(query):
            for database, schema, item in _sql_table_parts(m_text(literal), False) or []:
                place(target, database or None, schema or None, item)
        return found

    def _fallback(self, query: _Query) -> tuple[SourceLocation, Optional[SourceLocation]]:
        """
        What an object goes on when the step it is applied to cannot be told.

        Args:
            query: The query naming the object

        Returns:
            (base location, connection): the one connection of the query and the queries it
            refers to, when there is one; else no server or database (None as connection), with
            the connector they all share or "M".
        """
        connections = [
            call.location
            for reached in self.reachable(query)
            for call in reached.calls
            if call.kind == "connection"
        ]
        connections = list(dict.fromkeys(connections))
        if len(connections) == 1:
            return connections[0], connections[0]
        connectors = {connection.connector for connection in connections}
        return SourceLocation(connectors.pop() if len(connectors) == 1 else "M"), None

    def _navigation(self, query: _Query, fields: int) -> Optional[_Target]:
        """navigated() for the {[...]} accessor whose record's fields begin at fields."""
        code = query.code
        position = _skip_space_back(code, fields)
        if not position or code[position - 1] != "[":
            return None
        position = _skip_space_back(code, position - 1)
        if not position or code[position - 1] != "{":
            return None
        return self.navigated(query, position - 1)

    def _native_queries(self, query: _Query) -> list[tuple[Optional[_Target], str]]:
        """Each native SQL literal of a query with what it runs on (see resolve)."""
        code, found = query.code, []
        for match in _NATIVE_QUERY.finditer(code):
            arguments = _call_arguments(code, match.end())[0]
            literal = re.match(r"\s*" + _M_STRING, arguments[1]) if len(arguments) > 1 else None
            if literal:
                source = (match.end(), match.end() + len(arguments[0]))
                found.append((self.resolve(query, *source, set()), literal.group(1)))
        for match in _QUERY_OPTION.finditer(code):
            call = next((c for c in query.calls if c.start < match.start() < c.end), None)
            found.append((_Target(call) if call else None, match.group(1)))
        return found


def _step_on(target: _Target, accessor: str) -> _Target:
    """
    What a {...} navigation step applied to a connection stands for.

    Args:
        target: What the step is applied to (not a table)
        accessor: The step, "{" to "}"

    Returns:
        The target with its database for the first database Name step on a Sql.Databases call;
        a table after a Schema/Item, Lakehouse table or object Name step; else unchanged.
    """
    connector = target.call.location.connector
    step = _NAME_NAVIGATION.match(accessor)
    kind = (step.group(2) or "").lower() if step else ""
    database_step = connector == "Sql.Databases" and kind in ("", "database")
    if step and database_step and target.database is None:
        return target._replace(database=step.group(1))
    if _SCHEMA_ITEM.search(accessor) or _LAKEHOUSE_TABLE.search(accessor):
        return target._replace(table=True)
    if step and connector in _NAME_CONNECTORS and kind not in _CONTAINER_KINDS:
        return target._replace(table=True)
    return target


def _locations(expression: str, queries: dict[str, str], name: str) -> list[SourceLocation]:
    """
    The locations of an M query's sources and of those of the queries it refers to.

    Args:
        expression: The M query
        queries: Other queries by name (parameters, shared expressions, other tables' queries)
        name: This query's own name (never followed as a reference)

    Returns:
        As source_locations(): files and objects in the order found (this query first, then
        the queries it refers to), then the connections no object was placed on; the readers
        of another step's binary only when there is nothing else.
    """
    locator = _Locator(queries, name)
    located, connections, readers, used = [], [], [], set()
    for query in locator.reachable(locator.parse(expression)):
        located += [call.location for call in query.calls if call.kind == "file"]
        for location, connection in locator.objects(query):
            located.append(location)
            used.add(connection)
        connections += [call.location for call in query.calls if call.kind == "connection"]
        readers += [call.location for call in query.calls if call.kind == "reader"]
    bare = [connection for connection in connections if connection not in used]
    return list(dict.fromkeys(located + bare)) or list(dict.fromkeys(readers))


def _connector_calls(expression: str) -> list[tuple[str, list[str], int, int]]:
    """
    Each connector call of an M query, comments skipped.

    A connector in another's arguments (Excel.Workbook(Web.Contents(...))) belongs to that
    call; the Json.Document of entered data is left out.

    Args:
        expression: The M query

    Returns:
        (connector, its arguments as _call_arguments() gives them, where its name begins, its
        closing bracket) per call, in the order written.
    """
    code = _without_comments(expression)
    calls, end = [], 0
    for match in _CONNECTOR.finditer(code):
        if match.start() < end:
            continue
        arguments, end = _call_arguments(code, match.end())
        connector = match.group(1)
        if connector == "Json.Document" and re.match(
            r"\s*Binary\.Decompress", arguments[0] if arguments else ""
        ):
            continue
        calls.append((connector, arguments, match.start(), end))
    return calls


def _chain_start(query: _Query, end: int) -> Optional[int]:
    """
    Where the name or call ending at end begins, with the {...} / [...] accessors before end.

    Source{[Name="db"]}[Data]{...} -> where Source begins; Sql.Database("srv", "db"){...} ->
    where Sql.Database begins. None when something else ends there.
    """
    code, position = query.code, end
    while True:
        position = _skip_space_back(code, position)
        if not position:
            return None
        char = code[position - 1]
        if char == "?" and position > 1 and code[position - 2] in "]}":
            position -= 1
        elif char in "]}":
            position = query.openers.get(position - 1)
            if position is None:
                return None
        elif char == ")":
            opener = query.openers.get(position - 1)
            return None if opener is None else _word_start(code, _skip_space_back(code, opener))
        elif char == '"':
            start = query.strings.get(position)
            return start if start is not None and code[start] == "#" else None
        else:
            return _word_start(code, position)


def _word_start(code: str, end: int) -> Optional[int]:
    """Where the name ending at end begins (None when no name ends there)."""
    start = end
    while start and (code[start - 1].isalnum() or code[start - 1] in "_."):
        start -= 1
    return start if start < end and _WORD.fullmatch(code, start, end) else None


def _skip_space(code: str, position: int, end: int) -> int:
    """The first position from position on (before end) that is not whitespace."""
    while position < end and code[position].isspace():
        position += 1
    return position


def _skip_space_back(code: str, position: int) -> int:
    """position moved back over the whitespace before it."""
    while position and code[position - 1].isspace():
        position -= 1
    return position


def _web_path(arguments: list[str], queries: dict[str, str]) -> Optional[str]:
    """
    The address Web.Contents(url, [options]) reads: the url, joined with the options'
    RelativePath by one "/". None when the url or the RelativePath is not text (see
    _text_value), or the options are not a record literal (they may hold a RelativePath).
    """
    url = _text_value(arguments[0] if arguments else None, queries)
    options = arguments[1].strip() if len(arguments) > 1 else ""
    if options in ("", "null"):
        return url
    if not options.startswith("["):
        return None
    fields, close = _call_arguments(options, 1)
    if close != len(options) - 1:
        return None  # more than a record: [...] & x
    relative = next(
        (
            field.group(3)
            for field in (re.match(_STEP.pattern + r"(.*)\Z", item, re.DOTALL) for item in fields)
            if field and _name_of(field) == "RelativePath"
        ),
        None,
    )
    if relative is None:
        return url
    relative = _text_value(relative, queries)
    if url is None or relative is None:
        return None
    return url.rstrip("/") + "/" + relative.lstrip("/")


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
    value = _TEXT_QUERY.fullmatch(_without_comments(queries.get(reference, "")))
    return m_text(value.group(1)) if value else None
