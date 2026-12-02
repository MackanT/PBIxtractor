"""Tests for source detection in M queries and native SQL (m_sources.py)."""

from pbixtractor.m_sources import (
    NATIVE_SQL,
    SourceLocation,
    m_sources,
    m_text,
    source_locations,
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
