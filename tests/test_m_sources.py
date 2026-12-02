"""Tests for source detection in M queries and native SQL (m_sources.py)."""

from pbixtractor.m_sources import (
    NATIVE_SQL,
    SourceLocation,
    m_sources,
    m_text,
    source_locations,
    sql_locations,
    sql_tables,
)
from pbixtractor.semantic_model import Partition


def test_sql_tables_joins_brackets_and_ctes():
    sql = """
        WITH recent AS (SELECT * FROM [dbo].[FactSales] WHERE [Date] > '2024-01-01')
        SELECT r.*, c.Name
        FROM recent r
        JOIN dim.Customer c ON c.Id = r.CustomerId
        LEFT JOIN Warehouse.gold.DimDate d ON d.DateKey = r.DateKey
        WHERE r.Id IN (SELECT Id FROM staging.Keep)
    """
    tables = sql_tables(sql)
    assert sorted(tables) == [
        "Warehouse.gold.DimDate",
        "dbo.FactSales",
        "dim.Customer",
        "staging.Keep",
    ]
    assert sql_tables(sql) == tables  # stable order


def test_sql_tables_unparseable():
    assert sql_tables("SELEC nonsense FROM (") is None


def test_m_text_unescapes():
    assert m_text('SELECT ""a b"" FROM t#(lf)WHERE x = 1') == 'SELECT "a b" FROM t\nWHERE x = 1'


def test_native_query_in_m():
    m = """let
    Source = Sql.Database("server", "db"),
    Result = Value.NativeQuery(Source, "SELECT s.Amount FROM dbo.Sales s#(lf)JOIN dbo.Region r ON r.Id = s.RegionId", null, [EnableFolding=true])
in
    Result"""
    assert m_sources(m) == ("Sql.Database", ["dbo.Sales", "dbo.Region"])


def test_query_option_in_m():
    m = 'let Source = Sql.Database("srv", "db", [Query="select * from ""sales"".""Orders"""]) in Source'
    assert m_sources(m) == ("Sql.Database", ["sales.Orders"])


def test_unparseable_native_query_keeps_placeholder():
    m = 'let Source = Sql.Database("srv", "db", [Query="EXEC dbo.GetSales @x = " & Text.From(p)]) in Source'
    connector, objects = m_sources(m)
    assert connector == "Sql.Database"
    assert objects in ([NATIVE_SQL], [])  # a procedure call names no table


def test_name_navigation_on_single_database():
    m = """let
    Source = Sql.Database(#"ConnectionString", "gold"),
    nav = Source{[Name="vw_dim_property"]}[Data]
in
    nav"""
    assert m_sources(m) == ("Sql.Database", ["vw_dim_property"])


def test_name_navigation_ignored_for_multi_database_connector():
    # Sql.Databases: the first Name is the database, the object comes from Schema/Item
    m = """let
    Source = Sql.Databases("srv"),
    db = Source{[Name="gold"]}[Data],
    tbl = db{[Schema="dbo",Item="DimCustomer"]}[Data]
in
    tbl"""
    assert m_sources(m) == ("Sql.Databases", ["dbo.DimCustomer"])


def test_lakehouse_navigation():
    m = """let
    Source = Lakehouse.Contents(null),
    ws = Source{[workspaceId="abc"]}[Data],
    lh = ws{[lakehouseId="def"]}[Data],
    tbl = lh{[Id="dim_date",ItemKind="Table"]}[Data]
in
    tbl"""
    assert m_sources(m) == ("Lakehouse.Contents", ["dim_date"])


def test_entered_data():
    m = (
        'let Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i44FAA==", '
        "BinaryEncoding.Base64), Compression.Deflate))) in Source"
    )
    assert m_sources(m) == ("Entered data", [])


def test_references_to_other_queries_are_followed():
    queries = {
        "ConnectionString": '"srv.database.windows.net" meta [IsParameterQuery=true, Type="Text"]',
        "versions_lh": 'let S = Sql.Database(ConnectionString, "gold"), '
        'T = S{[Schema="dbo",Item="vw_versions_lh"]}[Data] in T',
        "versions comments": 'let S = Sql.Database(ConnectionString, "gold"), '
        'T = S{[Schema="dbo",Item="vw_comments"]}[Data] in T',
    }
    m = """let
    Source = Table.Combine({versions_lh, #"versions comments"}),
    Distinct = Table.Distinct(Source)
in
    Distinct"""
    assert m_sources(m, queries, "dim_version") == (
        "Sql.Database",
        ["dbo.vw_versions_lh", "dbo.vw_comments"],
    )


def test_own_step_and_self_are_not_references():
    queries = {
        "Source": 'let S = Sql.Database("a", "b"), T = S{[Schema="x",Item="wrong"]}[Data] in T',
        "dim_a": "let Source = dim_a in Source",
    }
    m = 'let Source = Csv.Document(File.Contents("c:/a.csv")) in Source'
    assert m_sources(m, queries, "dim_a") == ("Csv.Document", [])
    assert m_sources(queries["dim_a"], queries, "dim_a") == ("M", [])


def test_field_access_and_library_functions_are_not_references():
    queries = {
        "Customer": 'let S = Sql.Database("a", "b"), T = S{[Schema="dbo",Item="DimCustomer"]}[Data] in T',
        "Date": 'let S = Sql.Database("a", "b"), T = S{[Schema="dbo",Item="DimDate"]}[Data] in T',
    }
    m = """let
    Source = Sql.Database("srv", "db"),
    Sales = Source{[Schema="dbo",Item="FactSales"]}[Data],
    Added = Table.AddColumn(Sales, "Y", each Date.Year([OrderDate]) & [Customer])
in
    Added"""
    assert m_sources(m, queries, "Sales") == ("Sql.Database", ["dbo.FactSales"])


def test_native_query_with_commas_in_the_first_argument():
    m = """let
    Source = Sql.Database("srv", "db"),
    Db = Source{[Name="db",Kind="Database"]}[Data],
    Result = Value.NativeQuery(Db, "SELECT * FROM dbo.Fact", null, [EnableFolding=true])
in Result"""
    assert m_sources(m)[1] == ["dbo.Fact"]
    inline = 'Value.NativeQuery(Sql.Database("srv", "db"), "SELECT a FROM dim.X")'
    assert m_sources(inline)[1] == ["dim.X"]


def test_circular_references_stop():
    queries = {"a": "let x = b in x", "b": "let y = a in y"}
    assert m_sources(queries["a"], queries, "a") == ("M", [])


def test_directquery_sql_partition():
    partition = Partition(
        table="Sales",
        name="Sales",
        source_type="query",
        expression="SELECT * FROM dbo.Sales s JOIN dbo.Product p ON p.Id = s.ProductId",
    )
    assert partition.source_summary() == ("SQL query", "dbo.Sales, dbo.Product")


# --- source_locations(): where each source object lives --------------------------------------

FABRIC = "example.datawarehouse.fabric.microsoft.com"
PARAMETERS = {
    "Server": f'"{FABRIC}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
    "Database Name": '"lh_sales" meta [IsParameterQuery=true, Type="Text"]',
    "Plain Database": '"lh_plain"',  # a shared expression whose whole value is text
    "Built Server": '"srv" & ".example.com" meta [IsParameterQuery=true, Type="Text"]',
    "Folder": '"C:\\Data\\sales.csv" meta [IsParameterQuery=true, Type="Text"]',
}


def test_source_location_to_dict():
    location = SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "DimCustomer")
    assert location.to_dict() == {
        "connector": "Sql.Database",
        "server": "srv",
        "database": "lh_sales",
        "schema": "dbo",
        "item": "DimCustomer",
        "path": None,
    }
    assert list(location.to_dict()) == ["connector", "server", "database", "schema", "item", "path"]


def test_literal_server_and_database_with_schema_item():
    m = """let
    Source = Sql.Database("srv", "lh_sales"),
    Customer = Source{[Schema="dbo",Item="DimCustomer"]}[Data],
    Again = Source{[Schema="dbo",Item="DimCustomer"]}[Data]
in
    Again"""
    assert source_locations(m) == [
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "DimCustomer")
    ]  # deduplicated


def test_text_parameters_as_server_and_database():
    bare = 'let S = Sql.Database(Server, "lh_sales"), T = S{[Schema="dbo",Item="Fact"]}[Data] in T'
    quoted = (
        'let S = Sql.Database(#"Server", #"Database Name"), '
        'T = S{[Schema="dbo",Item="Fact"]}[Data] in T'
    )
    plain = 'let S = Sql.Database("srv", #"Plain Database"), T = S{[Schema="dbo",Item="Fact"]}[Data] in T'
    expected = SourceLocation("Sql.Database", FABRIC, "lh_sales", "dbo", "Fact")
    assert source_locations(bare, PARAMETERS, "Fact") == [expected]
    assert source_locations(quoted, PARAMETERS, "Fact") == [expected]
    assert source_locations(plain, PARAMETERS, "Fact") == [
        SourceLocation("Sql.Database", "srv", "lh_plain", "dbo", "Fact")
    ]


def test_parameter_that_is_not_plain_text_stays_unknown():
    m = (
        'let S = Sql.Database(#"Built Server", Missing), '
        'T = S{[Schema="dbo",Item="Fact"]}[Data] in T'
    )
    # Still listed with its object; the server is never guessed, an unknown query gives nothing
    assert source_locations(m, PARAMETERS, "Fact") == [
        SourceLocation("Sql.Database", None, None, "dbo", "Fact")
    ]
    computed = 'let S = Sql.Database("srv" & "x", Text.Upper("db")) in S'
    assert source_locations(computed) == [SourceLocation("Sql.Database")]


def test_sql_databases_database_from_name_step():
    with_kind = """let
    Source = Sql.Databases(Server),
    lh_sales = Source{[Name="lh_sales",Kind="Database"]}[Data],
    Fact = lh_sales{[Schema="dbo",Item="FactSales"]}[Data]
in
    Fact"""
    without_kind = with_kind.replace(',Kind="Database"', "")
    expected = [SourceLocation("Sql.Databases", FABRIC, "lh_sales", "dbo", "FactSales")]
    assert source_locations(with_kind, PARAMETERS, "Fact") == expected
    assert source_locations(without_kind, PARAMETERS, "Fact") == expected
    # m_sources() is unchanged: the database step is no object
    assert m_sources(without_kind, PARAMETERS, "Fact") == ("Sql.Databases", ["dbo.FactSales"])


def test_shared_connector_expression_navigated_from_another_query():
    queries = {
        **PARAMETERS,
        "Warehouse": 'Sql.Database(Server, #"Database Name")',
        "Endpoint": "let Source = Sql.Databases(Server) in Source",
    }
    m = 'let Source = Warehouse{[Schema="gold",Item="dim_date"]}[Data] in Source'
    assert source_locations(m, queries, "Date") == [
        SourceLocation("Sql.Database", FABRIC, "lh_sales", "gold", "dim_date")
    ]
    assert m_sources(m, queries, "Date") == ("Sql.Database", ["gold.dim_date"])  # unchanged
    # Sql.Databases in the shared expression: the navigating query's Name step is the database
    m = """let
    db = Endpoint{[Name="lh_sales"]}[Data],
    T = db{[Schema="dbo",Item="FactSales"]}[Data]
in
    T"""
    assert source_locations(m, queries, "Sales") == [
        SourceLocation("Sql.Databases", FABRIC, "lh_sales", "dbo", "FactSales")
    ]
    # Referring to the connection without navigating it lists the connection itself
    assert source_locations("let Source = Warehouse in Source", queries, "X") == [
        SourceLocation("Sql.Database", FABRIC, "lh_sales")
    ]


def test_sources_of_referenced_queries_keep_their_own_locations():
    queries = {
        "Old": 'let S = Sql.Database("srv", "db_old"), T = S{[Schema="dbo",Item="Sales"]}[Data] in T',
        "New": f'let S = Sql.Database("{FABRIC}", "lh_sales"), T = S{{[Schema="dbo",Item="Sales"]}}[Data] in T',
    }
    m = "let Source = Table.Combine({Old, New}) in Source"
    assert source_locations(m, queries, "Sales") == [
        SourceLocation("Sql.Database", "srv", "db_old", "dbo", "Sales"),
        SourceLocation("Sql.Database", FABRIC, "lh_sales", "dbo", "Sales"),
    ]


def test_name_navigation_gives_the_item():
    m = """let
    Source = Sql.Database("srv", "lh_sales"),
    Db = Source{[Name="lh_sales",Kind="Database"]}[Data],
    nav = Source{[Name="vw_dim_property"]}[Data]
in
    nav"""
    assert source_locations(m) == [
        SourceLocation("Sql.Database", "srv", "lh_sales", None, "vw_dim_property")
    ]


def test_native_sql_two_and_three_part_names():
    m = """let
    Source = Sql.Database("srv", "lh_sales"),
    Result = Value.NativeQuery(Source, "SELECT * FROM dbo.FactSales f#(lf)JOIN lh_ref.gold.DimDate d ON d.Id = f.DateId#(lf)JOIN Region r ON r.Id = f.RegionId", null, [EnableFolding=true])
in
    Result"""
    assert source_locations(m) == [
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "FactSales"),
        SourceLocation("Sql.Database", "srv", "lh_ref", "gold", "DimDate"),
        SourceLocation("Sql.Database", "srv", "lh_sales", None, "Region"),
    ]
    option = 'let Source = Sql.Database(Server, "lh_sales", [Query="select * from gold.dim_date"]) in Source'
    assert source_locations(option, PARAMETERS) == [
        SourceLocation("Sql.Database", FABRIC, "lh_sales", "gold", "dim_date")
    ]


def test_connection_without_a_found_object_is_still_listed():
    m = 'let Source = Sql.Database("srv", "lh_sales"), R = Value.NativeQuery(Source, "SELECT 1") in R'
    assert source_locations(m) == [SourceLocation("Sql.Database", "srv", "lh_sales")]


def test_excel_over_web_and_file_contents():
    web = """let
    Source = Excel.Workbook(Web.Contents("https://example.sharepoint.com/sites/s/Budget.xlsx"), null, true),
    Sheet = Source{[Item="Budget",Kind="Sheet"]}[Data]
in
    Sheet"""
    assert source_locations(web) == [
        SourceLocation("Excel.Workbook", path="https://example.sharepoint.com/sites/s/Budget.xlsx")
    ]
    file = (
        'let Source = Excel.Workbook(File.Contents("C:\\Data\\Budget.xlsx"), null, true) in Source'
    )
    assert source_locations(file) == [
        SourceLocation("Excel.Workbook", path="C:\\Data\\Budget.xlsx")
    ]
    computed = 'let Source = Excel.Workbook(File.Contents(Root & "Budget.xlsx")) in Source'
    assert source_locations(computed) == [SourceLocation("Excel.Workbook")]


def test_csv_with_a_text_parameter_as_its_path():
    m = 'let Source = Csv.Document(File.Contents(Folder), [Delimiter=",", Encoding=65001]) in Source'
    assert source_locations(m, PARAMETERS) == [
        SourceLocation("Csv.Document", path="C:\\Data\\sales.csv")
    ]


def test_sharepoint_and_web_sources():
    site = "https://example.sharepoint.com/sites/s"
    lists = f'let Source = SharePoint.Tables("{site}", [Implementation="2.0"]) in Source'
    assert source_locations(lists) == [SourceLocation("SharePoint.Tables", path=site)]
    # A folder of workbooks: the files come from SharePoint.Files, not from Excel.Workbook itself
    files = f"""let
    Source = SharePoint.Files("{site}", [ApiVersion = 15]),
    Books = Table.AddColumn(Source, "Book", each Excel.Workbook([Content]))
in
    Books"""
    assert source_locations(files) == [SourceLocation("SharePoint.Files", path=site)]
    web = 'let Source = Json.Document(Web.Contents("https://example.com/api/rates")) in Source'
    assert source_locations(web) == [
        SourceLocation("Json.Document", path="https://example.com/api/rates")
    ]
    bare = 'let Source = Web.Contents("https://example.com/data.xlsx"), B = Excel.Workbook(Source) in B'
    assert source_locations(bare) == [
        SourceLocation("Web.Contents", path="https://example.com/data.xlsx")
    ]


def test_entered_data_and_queries_without_a_connector_give_no_location():
    entered = (
        'let Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i44FAA==", '
        "BinaryEncoding.Base64), Compression.Deflate))) in Source"
    )
    assert source_locations(entered) == []
    assert source_locations('let Source = #table({"a"}, {{1}}) in Source') == []


def test_lakehouse_keeps_its_item_id_without_a_server():
    m = """let
    Source = Lakehouse.Contents(null),
    ws = Source{[workspaceId="abc"]}[Data],
    lh = ws{[lakehouseId="def"]}[Data],
    tbl = lh{[Id="dim_date",ItemKind="Table"]}[Data]
in
    tbl"""
    assert source_locations(m) == [SourceLocation("Lakehouse.Contents", item="dim_date")]


def test_circular_and_own_references_stop():
    queries = {"a": "let x = b in x", "b": "let y = a in y"}
    assert source_locations(queries["a"], queries, "a") == []


def test_partition_source_locations_per_kind():
    m = Partition(
        table="Sales",
        name="Sales",
        source_type="m",
        expression='let S = Sql.Database(Server, "lh_sales"), T = S{[Schema="dbo",Item="Fact"]}[Data] in T',
        queries=PARAMETERS,
    )
    assert m.source_locations() == [
        SourceLocation("Sql.Database", FABRIC, "lh_sales", "dbo", "Fact")
    ]
    calculated = Partition(
        table="Dates", name="Dates", source_type="calculated", expression="CALENDARAUTO()"
    )
    assert calculated.source_locations() == []
    entity = Partition(
        table="Date", name="Date", source_type="entity", entity_name="dim_date", schema_name="gold"
    )
    assert entity.source_locations() == [
        SourceLocation("Direct Lake", schema="gold", item="dim_date")
    ]
    query = Partition(
        table="Sales",
        name="Sales",
        source_type="query",
        expression="SELECT * FROM dbo.Sales s JOIN lh_ref.dbo.Product p ON p.Id = s.ProductId",
    )
    assert query.source_locations() == [
        SourceLocation("SQL query", schema="dbo", item="Sales"),
        SourceLocation("SQL query", database="lh_ref", schema="dbo", item="Product"),
    ]
    unreadable = Partition(table="X", name="X", source_type="query", expression="SELEC nonsense (")
    assert unreadable.source_locations() == [SourceLocation("SQL query")]
    policy = Partition(table="X", name="X", source_type="policyRange")
    assert policy.source_locations() == []
    # source_summary() is unchanged
    assert m.source_summary() == ("Sql.Database", "dbo.Fact")
    assert entity.source_summary() == ("Direct Lake", "gold.dim_date")


# --- source_locations(): each object on the connection it navigates -------------------------


def test_two_connections_in_one_query_each_navigated():
    m = """let
    a = Sql.Database("srv", "lh_sales"),
    b = Sql.Database(Server, "lh_ref"),
    db = b,
    Sales = a{[Schema="dbo",Item="FactSales"]}[Data],
    Dates = db{[Schema="gold",Item="DimDate"]}[Data],
    Rates = Value.NativeQuery(b, "SELECT * FROM gold.Rates"),
    Odd = Table.Buffer(a){[Schema="dbo",Item="Odd"]}[Data]
in
    Sales"""
    assert source_locations(m, PARAMETERS, "Sales") == [
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "FactSales"),
        # through the plain reference db = b
        SourceLocation("Sql.Database", FABRIC, "lh_ref", "gold", "DimDate"),
        # applied to something else than a step or query: two connections, so never guessed
        SourceLocation("Sql.Database", None, None, "dbo", "Odd"),
        SourceLocation("Sql.Database", FABRIC, "lh_ref", "gold", "Rates"),
    ]


def test_two_referenced_connection_queries_the_second_navigated():
    queries = {
        **PARAMETERS,
        "Old": 'Sql.Database("srv", "db_old")',
        "New": 'Sql.Database(Server, "lh_sales")',
    }
    m = """let
    Archive = Old,
    Sales = New{[Schema="dbo",Item="Sales"]}[Data]
in
    Table.Combine({Archive, Sales})"""
    assert source_locations(m, queries, "Sales") == [
        SourceLocation("Sql.Database", FABRIC, "lh_sales", "dbo", "Sales"),
        SourceLocation("Sql.Database", "srv", "db_old"),  # referred to, not navigated
    ]


def test_one_connection_takes_objects_it_cannot_be_told_for():
    m = """let
    Source = Sql.Database("srv", "lh_sales"),
    Buffered = Table.Buffer(Source),
    Fact = Buffered{[Schema="dbo",Item="Fact"]}[Data]
in
    Fact"""
    assert source_locations(m) == [SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "Fact")]


def test_query_reached_along_two_paths_gives_both_its_connection():
    queries = {
        "src": 'Sql.Database("srv", "lh_sales")',
        "B": 'let T = src{[Schema="dbo",Item="B"]}[Data] in T',
        "C": 'let T = src{[Schema="dbo",Item="C"]}[Data] in T',
    }
    m = "let Source = Table.Combine({B, C}) in Source"
    assert source_locations(m, queries, "BC") == [
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "B"),
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "C"),
    ]


def test_name_lookup_on_a_table_is_no_object():
    queries = {
        "Config": 'let S = Sql.Database("srv", "lh_sales"), T = S{[Schema="dbo",Item="Config"]}[Data] in T'
    }
    m = 'let Threshold = Config{[Name="Threshold"]}[Value] in Threshold'
    assert source_locations(m, queries, "Limit") == [
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "Config")
    ]


def test_sql_databases_database_is_the_name_step_on_it():
    site = "https://example.sharepoint.com/sites/s"
    m = f"""let
    Source = Sql.Databases("srv"),
    Files = SharePoint.Files("{site}", [ApiVersion = 15]),
    Book = Files{{[Name="Budget.xlsx"]}}[Content],
    lh_sales = Source{{[Name="lh_sales"]}}[Data],
    Fact = lh_sales{{[Schema="dbo",Item="FactSales"]}}[Data]
in
    Fact"""
    assert source_locations(m) == [
        SourceLocation("SharePoint.Files", path=site),
        SourceLocation("Sql.Databases", "srv", "lh_sales", "dbo", "FactSales"),
    ]
    # Without an object, the connection itself still gets the step on it as its database
    unnavigated = m.replace(',\n    Fact = lh_sales{[Schema="dbo",Item="FactSales"]}[Data]', "")
    assert source_locations(unnavigated) == [
        SourceLocation("SharePoint.Files", path=site),
        SourceLocation("Sql.Databases", "srv", "lh_sales"),
    ]


def test_comments_are_skipped():
    m = """let
    // Server moved; the old one was "srv-old, see the ticket
    Source = Sql.Database("srv" /* not "srv2, */, "lh_sales"), // the "main" one
    Fact = Source{[Schema="dbo",Item="Fact"]}[Data],
    /* Old = Sql.Database("commented", "out"),
       Gone = Old{[Schema="dbo",Item="Gone"]}[Data], */
    Rates = Json.Document(Web.Contents("https://example.com/api/rates"))
in
    Table.Combine({Fact, Rates})"""
    assert source_locations(m) == [
        SourceLocation("Json.Document", path="https://example.com/api/rates"),
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "Fact"),
    ]


def test_temporary_tables_give_no_location():
    sql = "SELECT * INTO #t FROM dbo.Fact; SELECT * FROM #t JOIN ##g ON 1 = 1 JOIN @v ON 1 = 1"
    m = f'let Source = Sql.Database("srv", "lh_sales"), R = Value.NativeQuery(Source, "{sql}") in R'
    assert source_locations(m) == [SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "Fact")]
    assert sql_locations("SELECT * FROM #t") == [SourceLocation("SQL query")]
    # sql_tables() and m_sources() are unchanged
    assert sql_tables(sql) == ["t", "dbo.Fact", "g", "v"]
    assert m_sources(m) == ("Sql.Database", ["t", "dbo.Fact", "g", "v"])


def test_connection_without_an_object_is_listed_beside_located_sources():
    queries = {
        "A": 'let S = Sql.Database("srv", "lh_sales"), T = S{[Schema="dbo",Item="Fact"]}[Data] in T',
        "B": 'let S = Sql.Database("srv", "lh_ref"), R = Value.NativeQuery(S, "SELEC nonsense FROM (") in R',
    }
    m = "let Source = Table.Combine({A, B}) in Source"
    assert source_locations(m, queries, "AB") == [
        SourceLocation("Sql.Database", "srv", "lh_sales", "dbo", "Fact"),
        SourceLocation("Sql.Database", "srv", "lh_ref"),
    ]


def test_web_contents_relative_path():
    queries = {
        **PARAMETERS,
        "Base Url": '"https://example.com/api/" meta [IsParameterQuery=true, Type="Text"]',
        "Rates Path": '"/rates" meta [IsParameterQuery=true, Type="Text"]',
    }
    literal = (
        'let Source = Json.Document(Web.Contents("https://example.com/api", '
        '[RelativePath="rates", Query=[day="1"]])) in Source'
    )
    assert source_locations(literal) == [
        SourceLocation("Json.Document", path="https://example.com/api/rates")
    ]
    parameters = (
        'let Source = Web.Contents(#"Base Url", [RelativePath=#"Rates Path"]), '
        "J = Json.Document(Source) in J"
    )
    assert source_locations(parameters, queries) == [
        SourceLocation("Web.Contents", path="https://example.com/api/rates")
    ]
    computed = literal.replace('"rates"', '"rates/" & Text.From(Day)')
    assert source_locations(computed) == [SourceLocation("Json.Document")]
    elsewhere = 'let Source = Web.Contents("https://example.com/api", Options) in Source'
    assert source_locations(elsewhere) == [SourceLocation("Web.Contents")]


def test_oracle_gives_the_server_only():
    m = """let
    Source = Oracle.Database("srv", [HierarchicalNavigation=true]),
    Employees = Source{[Schema="HR",Item="EMPLOYEES"]}[Data]
in
    Employees"""
    assert source_locations(m) == [
        SourceLocation("Oracle.Database", "srv", None, "HR", "EMPLOYEES")
    ]


def test_fabric_warehouse_gives_neither_server_nor_database():
    m = """let
    Source = Fabric.Warehouse([]),
    Workspace = Source{[workspaceId="abc"]}[Data],
    Warehouse = Workspace{[warehouseId="def"]}[Data],
    Fact = Warehouse{[Schema="dbo",Item="Fact"]}[Data]
in
    Fact"""
    assert source_locations(m) == [SourceLocation("Fabric.Warehouse", schema="dbo", item="Fact")]


def test_postgresql_gives_server_and_database():
    m = """let
    Source = PostgreSQL.Database("srv", "sales"),
    Orders = Source{[Schema="public",Item="orders"]}[Data],
    Customers = Source{[Name="customers"]}[Data]
in
    Orders"""
    assert source_locations(m) == [
        SourceLocation("PostgreSQL.Database", "srv", "sales", "public", "orders"),
        SourceLocation("PostgreSQL.Database", "srv", "sales", None, "customers"),
    ]
