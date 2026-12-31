from collections import OrderedDict
import copy
import os
import pytest
import time
from unittest.mock import patch

from marshmallow import ValidationError
from tlbx import json
import yaml

from .test_utils import *
from zillion.configs import load_warehouse_config, load_warehouse_config_from_env
from zillion.core import *
from zillion.datasource import *
from zillion.sql_utils import contains_aggregation, contains_sql_keywords
from zillion.warehouse import Warehouse


def test_zillion_config():
    if "ZILLION_CONFIG" in os.environ:
        del os.environ["ZILLION_CONFIG"]
    cfg = load_zillion_config()
    # Should load the dev config
    assert cfg["DATASOURCE_CONTEXTS"] != {}

    os.environ["ZILLION_LOG_LEVEL"] = "INFO"
    cfg = load_zillion_config()
    assert cfg["LOG_LEVEL"] == "INFO"

    os.environ["ZILLION_DEBUG"] = "true"
    cfg = load_zillion_config()
    set_log_level_from_config(cfg)
    assert default_logger.level == logging.DEBUG

    os.environ["ZILLION_DEBUG"] = "false"
    cfg = load_zillion_config()
    set_log_level_from_config(cfg)
    assert default_logger.level == logging.WARNING


def test_wh_config_init(config):
    pass


def test_wh_config_include(config):
    config["includes"] = ["test_include_wh_config.json"]
    wh = Warehouse(config=config)
    wh.get_metric("rpl_include")
    ds = wh.get_datasource("testdb1")
    assert not ds.metadata.tables["main.partners"].zillion.active


def test_wh_config_include_relative_to_loaded_file(tmp_path, monkeypatch):
    config_dir = tmp_path / "warehouse_configs"
    config_dir.mkdir()

    include_path = config_dir / "include.json"
    include_path.write_text(
        json.dumps(
            {
                "metrics": [{"name": "included_metric"}],
                "datasources": {"testdb1": {}},
            },
            indent=2,
        )
    )

    warehouse_path = config_dir / "warehouse.json"
    warehouse_path.write_text(
        json.dumps(
            {
                "includes": ["include.json"],
                "metrics": [{"name": "parent_metric"}],
            },
            indent=2,
        )
    )

    monkeypatch.chdir(tmp_path)
    cfg = load_warehouse_config(os.path.join("warehouse_configs", "warehouse.json"))

    assert [metric["name"] for metric in cfg["metrics"]] == [
        "included_metric",
        "parent_metric",
    ]
    assert "testdb1" in cfg["datasources"]


def test_datasource_config_init(ds_config):
    ds = DataSource("testdb1", config=ds_config)
    print()  # Format test output
    ds.print_info()
    assert ds


def test_load_remote_wh_config():
    cfg = load_warehouse_config(REMOTE_CONFIG_URL)


def test_wh_from_url_wh_config():
    f = "test_wh_config.json"
    wh = Warehouse(config=f)


def test_wh_from_yaml_url_wh_config():
    json_file = "test_wh_config.json"
    with open(json_file, "r") as jf:
        json_data = json.load(jf)
    yaml_file = json_file.replace("json", "yaml")
    with open(yaml_file, "w") as yf:
        yaml.dump(json_data, yf, indent=2, sort_keys=False)
    wh = Warehouse(config=yaml_file)


def test_load_wh_config_from_env():
    var = "ZILLION_TEST_WH_CONFIG"
    os.environ[var] = REMOTE_CONFIG_URL
    cfg = load_warehouse_config_from_env(var)


def test_wh_save_and_load():
    name = "test_warehouse_%s" % time.time()
    config_url = REMOTE_CONFIG_URL
    wh = Warehouse(config=config_url)
    wh_id = wh.save(name, config_url, meta=dict(test=1))
    wh = Warehouse.load(wh_id)
    assert wh.name == name
    Warehouse.delete(wh_id)


def test_wh_load_allows_known_legacy_params(saved_wh):
    wh_id = saved_wh.id
    conn = zillion_engine.connect()
    try:
        params = json.loads(saved_wh._load_warehouse(wh_id)["params"])
        params["nlp"] = True
        conn.execute(
            Warehouses.update()
            .where(Warehouses.c.id == wh_id)
            .values(params=json.dumps(params))
        )
    finally:
        conn.close()

    with patch("zillion.warehouse.warn") as warn_mock:
        loaded = Warehouse.load(wh_id)

    assert loaded.id == wh_id
    warn_mock.assert_called_once()


def test_datasource_metadata_init(ds_config):
    metadata = create_test_metadata(ds_config)
    ds = DataSource("testdb1", metadata=metadata)
    print()  # Format test output
    ds.print_info()
    assert ds


def test_datasource_metadata_and_config_init(ds_config):
    metadata = create_test_metadata(ds_config)
    del ds_config["connect"]
    # Pass metadata with existing zillion info as well as table config
    ds = DataSource("testdb1", metadata=metadata, config=ds_config)
    print()  # Format test output
    ds.print_info()
    assert ds


def test_datasource_from_config(ds_config):
    ds = DataSource("testdb1", config=ds_config)
    print()  # Format test output
    ds.print_info()
    assert ds


def test_datasource_skip_conversion_fields(ds_config):
    ds_config["skip_conversion_fields"] = True
    ds = DataSource("testdb1", config=ds_config)
    assert not ds.has_dimension("sale_hour")


def test_datasource_config_data_url(ds_config):
    ds_config["connect"] = {
        "params": {
            "data_url": "https://github.com/totalhack/zillion/blob/master/tests/testdb1?raw=true",
            "if_exists": "replace",
        }
    }
    ds = DataSource("testdb1", config=ds_config)
    print()  # Format test output
    ds.print_info()
    assert ds


def test_datasource_config_data_url_replace_after(ds_config):
    ds_config["connect"] = {
        "params": {
            "data_url": "https://github.com/totalhack/zillion/blob/master/tests/testdb1?raw=true",
            "if_exists": "replace_after",
            "replace_after": "0 minutes",
        }
    }
    ds = DataSource("testdb1", config=ds_config)
    fname = "/tmp/testdb1.db"
    mtime = get_modified_time(fname)
    assert (time.time() - mtime) < 5  # Make sure the file is ~new
    assert ds

    ds_config["connect"]["params"]["replace_after"] = "1 minutes"
    ds = DataSource("testdb1", config=ds_config)
    new_mtime = get_modified_time(fname)
    assert new_mtime == mtime  # Make sure it was not replaced


def test_parse_replace_after():
    assert int(parse_replace_after("1 seconds")) == 1
    assert int(parse_replace_after("1 Minutes")) == 60
    assert int(parse_replace_after("10 hours")) == 60 * 60 * 10
    assert int(parse_replace_after("1.2 days")) == 60 * 60 * 24 * 1.2
    assert int(parse_replace_after("0 weeks")) == 0

    with pytest.raises(ZillionException):
        parse_replace_after(" weeks")
    with pytest.raises(ZillionException):
        parse_replace_after("a weeks")
    with pytest.raises(ZillionException):
        parse_replace_after("1 x")


def test_datasource_from_db_file(ds_config):
    ds_name = "testdb1"
    data_url = "https://github.com/totalhack/zillion/blob/master/tests/testdb1?raw=true"
    ds = DataSource.from_db_file(
        data_url, name=ds_name, config=ds_config, if_exists="replace"
    )
    assert ds
    print()  # Format test output
    ds.print_info()

    # Test with local file URL
    ds = DataSource.from_db_file("testdb1", config=ds_config, if_exists="replace")
    assert ds
    print()  # Format test output
    ds.print_info()


def test_datasource_config_table_data_url(adhoc_config):
    ds_config = adhoc_config["datasources"]["test_adhoc_db"]
    ds = DataSource("test_adhoc_db", config=ds_config)
    print()  # Format test output
    ds.print_info()
    assert ds


def test_datasource_metadata_and_table_data_url(ds_config, adhoc_config):
    copyfile("testdb1", "/tmp/testdb1")
    ds_config["connect"] = "sqlite:////tmp/testdb1"
    metadata = create_test_metadata(ds_config)
    del ds_config["connect"]

    drop_metadata_table_if_exists(metadata, "main.dma_zip")
    # Borrow the adhoc table config that has a data_url setup
    adhoc_table_config = adhoc_config["datasources"]["test_adhoc_db"]["tables"][
        "main.dma_zip"
    ]
    ds_config["tables"]["main.dma_zip"] = adhoc_table_config

    try:
        ds = DataSource("testdb1", metadata=metadata, config=ds_config)
        assert "main.dma_zip" in metadata.tables
    finally:
        drop_metadata_table_if_exists(metadata, "main.dma_zip")


def test_datasource_apply_config_table_data_url(ds_config, adhoc_config):
    copyfile("testdb1", "/tmp/testdb1")
    ds_config["connect"] = "sqlite:////tmp/testdb1"
    metadata = create_test_metadata(ds_config)
    del ds_config["connect"]

    drop_metadata_table_if_exists(metadata, "main.dma_zip")

    try:
        ds = DataSource("testdb1", metadata=metadata, config=ds_config)
        # Borrow the adhoc table config that has a data_url setup
        adhoc_table_config = adhoc_config["datasources"]["test_adhoc_db"]["tables"][
            "main.dma_zip"
        ]
        ds_config["tables"]["main.dma_zip"] = adhoc_table_config
        ds.apply_config(ds_config)

        assert "main.dma_zip" in metadata.tables
    finally:
        drop_metadata_table_if_exists(metadata, "main.dma_zip")


def test_warehouse_init(config):
    ds = DataSource("testdb1", config=config["datasources"]["testdb1"])
    wh = Warehouse(config=config, datasources=[ds])
    assert len(wh.datasources) == 2


def test_warehouse_no_config(ds_config):
    ds = DataSource("testdb1", config=ds_config)
    wh = Warehouse(datasources=[ds])
    assert wh.get_dimension_names()
    assert len(wh.datasource_names) == 1


def test_warehouse_has_zillion_info_no_config(ds_config):
    ds = DataSource("testdb1", config=ds_config)
    for table in ds.metadata.tables.values():
        table.info["zillion"].type = TableTypes.METRIC
    wh = Warehouse(datasources=[ds])
    assert not wh.get_datasource("testdb1").dimension_tables


def test_field_display_name(config):
    wh = Warehouse(config=config)
    partner_name = wh.get_field("partner_name")  # Regular dim/field
    assert partner_name.display_name == "Partner Name"
    rpl = wh.get_field("rpl")  # Formula Metric
    assert rpl.display_name == "Revenue/Lead"
    main_sales_created_at = wh.get_field("main_sales_created_at")  # Field from column
    assert main_sales_created_at.display_name == "Main Sales Created At"
    sale_hour = wh.get_field("sale_hour")  # Auto conversion field
    assert sale_hour.display_name == "Sale Hour"


def test_field_description(config):
    wh = Warehouse(config=config)
    partner_name = wh.get_field("partner_name")  # Regular dim/field
    assert partner_name.description is None
    print(partner_name.display_name, partner_name.description)
    rpl = wh.get_field("rpl")  # Formula Metric
    assert rpl.description is not None
    print(rpl.display_name, rpl.description)
    sale_hour = wh.get_field("sale_hour")  # Auto conversion field
    assert sale_hour.description is not None
    print(sale_hour.display_name, sale_hour.description)


def test_field_meta(config):
    wh = Warehouse(config=config)
    field = wh.get_field("rpl")
    assert field.meta and field.meta["metafield"] == "metavalue"


def test_reserved_field_name(config):
    config["datasources"]["testdb1"]["metrics"].append(
        {"name": "row_hash", "type": "integer", "aggregation": AggregationTypes.SUM}
    )
    ds = DataSource("testdb1", config=config["datasources"]["testdb1"])
    with pytest.raises(WarehouseException):
        wh = Warehouse(config=config, datasources=[ds])


def test_field_name_starts_with_number(config):
    config["datasources"]["testdb1"]["metrics"].append(
        {"name": "1test", "type": "integer", "aggregation": AggregationTypes.SUM}
    )
    with pytest.raises(ValidationError):
        ds = DataSource("testdb1", config=config["datasources"]["testdb1"])


def test_dimension_to_config(config):
    wh = Warehouse(config=config)
    field = wh.get_dimension("partner_name")
    info(field.to_config())


def test_metric_to_config(config):
    wh = Warehouse(config=config)
    field = wh.get_metric("revenue")
    cfg = field.to_config()
    assert "formula" not in cfg
    info(cfg)


def test_formula_metric_to_config(config):
    wh = Warehouse(config=config)
    field = wh.get_metric("rpl")
    cfg = field.to_config()
    assert "type" not in cfg
    info(cfg)


def test_get_metric_configs(config):
    wh = Warehouse(config=config)
    metrics = wh.get_metric_configs()
    assert "revenue" in metrics


def test_get_dimension_configs(config):
    wh = Warehouse(config=config)
    dims = wh.get_dimension_configs()
    assert "partner_name" in dims


def test_dimension_copy(config):
    wh = Warehouse(config=config)
    field = wh.get_dimension("partner_name")
    info(field.copy())


def test_metric_copy(config):
    wh = Warehouse(config=config)
    field = wh.get_metric("revenue")
    info(field.copy())


def test_formula_metric_copy(config):
    wh = Warehouse(config=config)
    field = wh.get_metric("rpl")
    info(field.copy())


def test_warehouse_technical_within_formula(config):
    config["metrics"].append(
        {
            "name": "revenue_ma_5_sum_5",
            "aggregation": AggregationTypes.SUM,
            "rounding": 2,
            "formula": "{revenue_ma_5}/{revenue_sum_5}",
        }
    )
    with pytest.raises(InvalidFieldException):
        wh = Warehouse(config=config)


def test_warehouse_metric_divisor(config):
    wh = Warehouse(config=config)
    # These are dynamically generated from the divisors config on the revenue metric
    assert wh.has_metric("revenue_per_lead")
    assert wh.has_metric("revenue_per_sale")


def test_warehouse_metric_multiple_aggregations(config):
    wh = Warehouse(config=config)
    # These are dynamically generated for metrics that have multiple aggregations
    assert wh.has_metric("sales_sum_custom_name")
    assert wh.has_metric("sales_variant_mean")


def test_warehouse_remote_datasource_config(config):
    config["datasources"]["testdb2"] = (
        "https://raw.githubusercontent.com/totalhack/zillion/master/tests/test_sqlite_ds_config.json"
    )
    wh = Warehouse(config=config)
    assert wh.has_metric("aggr_sales")


def test_warehouse_remote_csv_table(adhoc_config):
    table_config = adhoc_config["datasources"]["test_adhoc_db"]["tables"][
        "main.dma_zip"
    ]
    table_config["adhoc_table_options"] = {"nrows": 30}
    wh = Warehouse(config=adhoc_config)
    assert wh.has_dimension("Zip_Code")


def test_warehouse_remote_google_sheet(adhoc_config):
    url = "https://docs.google.com/spreadsheets/d/1iCzY4av_tinUpG2Q0mQhbxd77XOREwfbPAVZPObzFeE/edit?usp=sharing"
    adhoc_config["datasources"]["test_adhoc_db"]["tables"]["main.dma_zip"][
        "data_url"
    ] = url
    wh = Warehouse(config=adhoc_config)
    assert wh.has_dimension("Zip_Code")


def test_warehouse_remote_xlsx_table(adhoc_config):
    url = (
        "https://raw.githubusercontent.com/totalhack/zillion/master/tests/dma_zip.xlsx"
    )
    adhoc_config["datasources"]["test_adhoc_db"]["tables"]["main.dma_zip"][
        "data_url"
    ] = url
    wh = Warehouse(config=adhoc_config)
    assert wh.has_dimension("Zip_Code")


def test_warehouse_remote_json_table(adhoc_config):
    url = (
        "https://raw.githubusercontent.com/totalhack/zillion/master/tests/dma_zip.json"
    )
    adhoc_config["datasources"]["test_adhoc_db"]["tables"]["main.dma_zip"][
        "data_url"
    ] = url
    wh = Warehouse(config=adhoc_config)
    assert wh.has_dimension("Zip_Code")


def test_warehouse_remote_html_table(adhoc_config):
    url = (
        "https://raw.githubusercontent.com/totalhack/zillion/master/tests/dma_zip.html"
    )
    adhoc_config["datasources"]["test_adhoc_db"]["tables"]["main.dma_zip"][
        "data_url"
    ] = url
    wh = Warehouse(config=adhoc_config)
    wh.print_info()
    assert wh.has_dimension("Zip_Code")


def test_reuse_existing_remote_table(adhoc_config):
    ds_name = "test_adhoc_db"
    ds_configs = adhoc_config["datasources"]

    for ds_name, ds_config in ds_configs.items():
        for table in ds_config["tables"].values():
            table["if_exists"] = IfExistsModes.IGNORE

    ds = DataSource(ds_name, config=ds_configs[ds_name])
    ds = DataSource(ds_name, config=ds_configs[ds_name])
    for ds_name, ds_config in ds_configs.items():
        for table in ds_config["tables"].values():
            table["if_exists"] = IfExistsModes.FAIL
    with pytest.raises(ValueError):
        dsf = DataSource(ds_name, config=ds_configs[ds_name])


def test_bad_table_data_url(ds_config):
    ds_config["tables"]["main.sales"]["data_url"] = "test"
    with pytest.raises(AssertionError):
        ds = DataSource("test", config=ds_config)


def test_warehouse_from_data_file():
    url = (
        "https://raw.githubusercontent.com/totalhack/zillion/master/tests/dma_zip.xlsx"
    )
    wh = Warehouse.from_data_file(url, ["Zip_Code"])
    wh.print_info()
    assert wh.has_dimension("Zip_Code")


def test_warehouse_from_db_file():
    data_url = "https://github.com/totalhack/zillion/blob/master/tests/testdb1?raw=true"
    wh = Warehouse.from_db_file(data_url, if_exists="replace")
    wh.print_info()


def test_column_config_override(config):
    table_config = config["datasources"]["testdb1"]["tables"]["main.sales"]
    table_config["columns"]["revenue"]["active"] = False
    wh = Warehouse(config=config)
    assert not "sales" in wh.get_datasource("testdb1").get_tables_with_field("revenue")


def test_table_config_override(config):
    table_config = config["datasources"]["testdb1"]["tables"]["main.sales"]
    table_config["active"] = False
    wh = Warehouse(config=config)
    assert not wh.get_datasource("testdb1").has_table("main.sales")


def test_no_create_fields_no_columns(config):
    table_config = config["datasources"]["testdb1"]["tables"]["main.partners"]
    del table_config["columns"]
    table_config["create_fields"] = False
    with pytest.raises(ZillionException):
        wh = Warehouse(config=config)


def test_no_create_fields_has_columns(config):
    del config["datasources"]["testdb2"]
    campaigns_config = config["datasources"]["testdb1"]["tables"]["main.campaigns"]
    campaigns_config["create_fields"] = False
    # This will raise an error because the fields referenced in the columns'
    # field lists don't exist
    with pytest.raises(WarehouseException):
        wh = Warehouse(config=config)


def test_no_create_fields_field_exists_has_columns(config):
    del config["datasources"]["testdb2"]
    table_config = config["datasources"]["testdb1"]["tables"]["main.partners"]
    table_config["create_fields"] = False
    wh = Warehouse(config=config)
    # ds_partner_name was already defined, make sure it doesnt get overwritten
    dim = wh.get_dimension("ds_partner_name")
    assert dim.sa_type.length == 50


def test_create_fields_no_columns(config):
    del config["datasources"]["testdb2"]
    table_config = config["datasources"]["testdb1"]["tables"]["main.partners"]
    table_config["create_fields"] = True
    del table_config["columns"]
    table_config["primary_key"] = ["fake_field"]
    # Primary key mismatch in parent/child relationship with partners/campaigns
    with pytest.raises(ZillionException):
        wh = Warehouse(config=config)


def test_create_fields_has_columns(config):
    del config["datasources"]["testdb2"]
    table_config = config["datasources"]["testdb1"]["tables"]["main.partners"]
    table_config["create_fields"] = True
    wh = Warehouse(config=config)
    assert wh.has_dimension("partner_id")
    assert wh.has_dimension("partner_name")
    assert not wh.has_dimension("partners_name")
    # This one is auto-generated with create_fields, so it has a default naming
    # style:
    assert wh.has_dimension("main_partners_created_at")


def test_get_dimension_table_set(wh):
    possible = [{"partner_id", "partner_name"}, {"campaign_name", "partner_name"}]

    impossible = [
        {"lead_id", "partner_id"},
        {"sale_id", "lead_id", "campaign_name", "partner_name"},
    ]

    for grain in possible:
        ts = wh.get_dimension_table_set(grain, grain)

    for grain in impossible:
        with pytest.raises(UnsupportedGrainException):
            ts = wh.get_dimension_table_set(grain, grain)


def test_get_metric_table_set(wh):
    possible = [
        ("leads", {"partner_id", "partner_name"}),
        ("leads", {"campaign_name", "partner_name"}),
        ("revenue", {"campaign_name", "partner_name", "lead_id"}),
    ]

    impossible = [("leads", {"sale_id"})]

    for metric, grain in possible:
        wh.get_metric_table_set(metric, grain, grain)

    for metric, grain in impossible:
        with pytest.raises(UnsupportedGrainException):
            wh.get_metric_table_set(metric, grain, grain)


def test_get_supported_dimensions(wh):
    metrics = ["leads", "main_sales_quantity"]
    dims = wh._get_supported_dimensions(metrics)
    assert dims & {"campaign_name", "partner_name"}
    assert not (dims & {"sale_id"})


def test_contains_aggregation():
    sql_with_aggr = [
        "select sum(column) from table",
        "select avg(column) from table",
        "sum(column)",
        "avg(column)",
    ]

    sql_without_aggr = [
        "select column from table",
        "column",
        "a + b",
        "(a) + (b)",
        "(a + b)",
        "sum",
        "sum + avg",
    ]

    for sql in sql_with_aggr:
        assert contains_aggregation(sql)

    for sql in sql_without_aggr:
        assert not contains_aggregation(sql)


def test_contains_sql_keyword():
    sql_with_keywords = [
        "select col from table",
        "drop table",
        "delete from *",
        # "where 1",
        # "column",
    ]

    sql_without_keywords = [
        "distinct",
        "avg(`select`)",
        "ifnull(col)",
        "avg(col)",
        "col",
        "a + b",
        "(a) + (b)",
        "(a + b)",
    ]

    for sql in sql_with_keywords:
        assert contains_sql_keywords(sql)

    for sql in sql_without_keywords:
        assert not contains_sql_keywords(sql)


def test_adhoc_datatable_no_columns():
    size = 10
    column_types = dict(partner_name=str, adhoc_metric=float)
    data = create_adhoc_data(column_types, size)

    name = "adhoc_table1"
    primary_key = ["partner_name"]

    dt = AdHocDataTable(
        name,
        data,
        TableTypes.METRIC,
        primary_key=primary_key,
        # With this setup it creates fields for all columns in the table
        columns=None,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
        use_full_column_names=True,
    )
    ds = DataSource.from_datatables("adhoc_ds", [dt])
    assert ds.has_dimension("main_adhoc_table1_partner_name")
    ds.print_info()


def test_adhoc_datatable_has_columns():
    size = 10
    column_types = dict(partner_name=str, adhoc_metric=float)
    data = create_adhoc_data(column_types, size)

    name = "adhoc_table1"
    primary_key = ["partner_name"]

    columns = OrderedDict(partner_name={"fields": ["partner_name"]})

    dt = AdHocDataTable(
        name,
        data,
        TableTypes.METRIC,
        primary_key=primary_key,
        # With this setup it will only create fields for columns specified
        columns=columns,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
    )
    ds = DataSource.from_datatables("adhoc_ds", [dt])
    assert ds.has_dimension("partner_name")
    assert not ds.has_metric("adhoc_metric")


def test_csv_datatable():
    name = "dma_zip"
    file_name = "dma_zip.csv"
    primary_key = ["Zip_Code"]

    columns = OrderedDict(
        Zip_Code={"fields": ["Zip_Code"]}, DMA_Code={"fields": ["DMA_Code"]}
    )

    dt = CSVDataTable(
        name,
        file_name,
        TableTypes.DIMENSION,
        primary_key=primary_key,
        columns=columns,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
    )
    ds = DataSource.from_datatables("adhoc_ds", [dt])
    ds.print_info()
    assert "Zip_Code" in ds.get_dimensions()


def test_excel_datatable():
    name = "dma_zip"
    file_name = "dma_zip.xlsx"
    primary_key = ["Zip_Code"]

    columns = OrderedDict(
        Zip_Code={"fields": ["Zip_Code"]}, DMA_Code={"fields": ["DMA_Code"]}
    )

    dt = ExcelDataTable(
        name,
        file_name,
        TableTypes.DIMENSION,
        primary_key=primary_key,
        columns=columns,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
    )
    ds = DataSource.from_datatables("adhoc_ds", [dt])
    dims = ds.get_dimensions()
    assert "Zip_Code" in dims
    assert "DMA_Description" not in dims


def test_json_datatable():
    name = "dma_zip"
    file_name = "dma_zip.json"
    primary_key = ["Zip_Code"]

    dt = JSONDataTable(
        name,
        file_name,
        TableTypes.DIMENSION,
        primary_key=primary_key,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
        use_full_column_names=True,
    )
    ds = DataSource.from_datatables("adhoc_ds", [dt])
    assert "main_dma_zip_Zip_Code" in ds.get_dimensions()


def test_html_datatable():
    name = "dma_zip"
    file_name = "dma_zip.html"
    primary_key = ["Zip_Code"]

    dt = HTMLDataTable(
        name,
        file_name,
        TableTypes.DIMENSION,
        primary_key=primary_key,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
        use_full_column_names=True,
    )
    ds = DataSource.from_datatables("adhoc_ds", [dt])
    assert "main_dma_zip_Zip_Code" in ds.get_dimensions()


def _dynamic_dimension_values_counter(warehouse_id, dim):
    calls = getattr(_dynamic_dimension_values_counter, "calls", 0) + 1
    _dynamic_dimension_values_counter.calls = calls
    if calls == 1:
        return ["alpha", "beta"]
    return ["alpha", "beta", "gamma"]


def test_load_zillion_config_env_coercion_and_prefix(monkeypatch):
    monkeypatch.setenv("ZILLION_DATASOURCE_QUERY_TIMEOUT", "12.5")
    monkeypatch.setenv("ZILLION_LOAD_TABLE_CHUNK_SIZE", "250")
    monkeypatch.setenv("ZILLION_DATASOURCE_MAX_JOINS", "null")
    monkeypatch.setenv("ZILLION_DEBUG", "false")
    monkeypatch.setenv("ZILLION_CUSTOM_ZILLION_KEY", "kept")

    cfg = load_zillion_config()
    assert cfg["DATASOURCE_QUERY_TIMEOUT"] == 12.5
    assert isinstance(cfg["DATASOURCE_QUERY_TIMEOUT"], float)
    assert cfg["LOAD_TABLE_CHUNK_SIZE"] == 250
    assert isinstance(cfg["LOAD_TABLE_CHUNK_SIZE"], int)
    assert cfg["DATASOURCE_MAX_JOINS"] is None
    assert cfg["DEBUG"] is False
    assert cfg["CUSTOM_ZILLION_KEY"] == "kept"


def test_get_sqla_criterion_expr_not_equal_list_uses_and():
    from zillion.sql_utils import get_sqla_criterion_expr, sqla_compile

    tbl = sa.Table("items", sa.MetaData(), sa.Column("partner", sa.String(32)))
    expr = get_sqla_criterion_expr(tbl.c.partner, ("partner", "!=", ["A", "B"]))
    compiled = sqla_compile(expr)
    assert " AND " in compiled
    assert " OR " not in compiled

    expr_null = get_sqla_criterion_expr(tbl.c.partner, ("partner", "!=", ["A", None]))
    compiled_null = sqla_compile(expr_null)
    assert "!= 'A'" in compiled_null
    assert "IS NOT NULL" in compiled_null
    assert " AND " in compiled_null


def test_is_valid_field_name_empty_string_raises_validation_error():
    from marshmallow.exceptions import ValidationError
    from zillion.configs import is_valid_field_name

    with pytest.raises(ValidationError, match="empty"):
        is_valid_field_name("")


def test_wh_config_circular_and_diamond_includes(tmp_path):
    from marshmallow.exceptions import ValidationError

    # Circular include: a -> b -> a
    a = tmp_path / "a.json"
    b = tmp_path / "b.json"
    a.write_text(json.dumps({"includes": ["b.json"], "datasources": {}}))
    b.write_text(json.dumps({"includes": ["a.json"], "datasources": {}}))
    with pytest.raises(ValidationError, match="Circular"):
        load_warehouse_config(str(a))

    # Diamond include: top -> left, right; both -> leaf (valid)
    leaf = tmp_path / "leaf.json"
    left = tmp_path / "left.json"
    right = tmp_path / "right.json"
    top = tmp_path / "top.json"
    leaf.write_text(
        json.dumps(
            {
                "dimensions": [{"name": "shared_dim", "type": "String(32)"}],
                "datasources": {},
            }
        )
    )
    left.write_text(json.dumps({"includes": ["leaf.json"], "datasources": {}}))
    right.write_text(json.dumps({"includes": ["leaf.json"], "datasources": {}}))
    top.write_text(
        json.dumps({"includes": ["left.json", "right.json"], "datasources": {}})
    )
    loaded = load_warehouse_config(str(top))
    assert any(d["name"] == "shared_dim" for d in loaded["dimensions"])


def test_dimension_values_preserve_order_and_refresh():
    from zillion.field import Dimension, sort_by_value_order

    ordered = ["high", "medium", "low"]
    dim = Dimension(
        "priority_band",
        "String(16)",
        values=ordered,
        sorter="zillion.field.sort_by_value_order",
    )
    assert dim.values == ordered
    series = pd.Series(["low", "high", "medium"])
    ranks = sort_by_value_order(0, dim, series).tolist()
    assert ranks == [2, 0, 1]

    _dynamic_dimension_values_counter.calls = 0
    dyn = Dimension(
        "dyn_dim",
        "String(16)",
        values="tests.test_core._dynamic_dimension_values_counter",
    )
    assert dyn.get_values(0) == ["alpha", "beta"]
    assert dyn.is_valid_value(0, "gamma") is False
    assert dyn.get_values(0, refresh=True) == ["alpha", "beta", "gamma"]
    assert dyn.is_valid_value(0, "gamma") is True


def test_reflect_metadata_reflect_only_skips_unrelated_schemas(monkeypatch):
    from types import SimpleNamespace
    import zillion.datasource as ds_mod

    calls = []

    class FakeMetadata:
        bind = SimpleNamespace(dialect=SimpleNamespace(name="mysql"))

        def is_bound(self):
            return True

        def reflect(self, schema=None, views=False, only=None):
            calls.append((schema, views, list(only) if only is not None else None))

    monkeypatch.setattr(
        ds_mod, "get_schemas", lambda bind: ["schema_a", "schema_b", "schema_c"]
    )
    ds_mod.reflect_metadata(FakeMetadata(), reflect_only=["schema_a.tbl1"])
    assert calls == [("schema_a", True, ["tbl1"])]


def test_adhoc_datatable_no_pk_renamed_pk_chunked_and_config_copy(tmp_path):
    db_path = tmp_path / "adhoc_opts.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")

    # 1. No primary key + chunked executemany
    df_no_pk = pd.DataFrame(
        {"label": ["a", "b", "c", "d", "e"], "val": [1, 2, 3, 4, 5]}
    )
    dt_no_pk = AdHocDataTable(
        "no_pk_tbl",
        df_no_pk,
        TableTypes.METRIC,
        primary_key=None,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
    )
    dt_no_pk.to_sql(engine, chunksize=2)
    with engine.connect() as conn:
        rows = conn.execute(
            "SELECT label, val FROM main.no_pk_tbl ORDER BY val"
        ).fetchall()
    assert [(r[0], r[1]) for r in rows] == [
        ("a", 1),
        ("b", 2),
        ("c", 3),
        ("d", 4),
        ("e", 5),
    ]

    # 2. Renamed primary key column with drop_dupes=True
    df_dupes = pd.DataFrame(
        {"partner_col": ["p1", "p1", "p2"], "amt": [10.0, 20.0, 30.0]}
    ).set_index("partner_col")
    dt_dupes = AdHocDataTable(
        "renamed_pk_tbl",
        df_dupes,
        TableTypes.METRIC,
        columns={
            "partner_col": {"fields": ["partner_alias"]},
            "amt": {"fields": ["amt"]},
        },
        primary_key=["partner_alias"],
        drop_dupes=True,
        if_exists=IfExistsModes.REPLACE,
        schema="main",
    )
    dt_dupes.to_sql(engine, chunksize=1)
    with engine.connect() as conn:
        rows = conn.execute(
            "SELECT partner_col, amt FROM main.renamed_pk_tbl ORDER BY partner_col"
        ).fetchall()
    assert [(r[0], r[1]) for r in rows] == [("p1", 10.0), ("p2", 30.0)]

    # 3. DataSource.from_datatables does not mutate caller config
    caller_cfg = {"connect": f"sqlite:///{db_path}", "tables": {}}
    orig_snapshot = copy.deepcopy(caller_cfg)
    ds = DataSource.from_datatables("adhoc_no_mutate", [dt_dupes], config=caller_cfg)
    assert caller_cfg == orig_snapshot
    assert "connect" in caller_cfg
    assert "main.renamed_pk_tbl" not in caller_cfg["tables"]
    assert ds.has_dimension("partner_alias")


def test_google_sheets_datatable_url_handling(monkeypatch):
    from zillion.datasource import GoogleSheetsDataTable

    captured = []
    monkeypatch.setattr(
        pd,
        "read_csv",
        lambda url, **kwargs: (captured.append(url), pd.DataFrame({"k": [1]}))[1],
    )
    csv_url = "https://docs.google.com/spreadsheets/d/abc123/export?format=csv"
    dt = GoogleSheetsDataTable(
        "gs", csv_url, TableTypes.DIMENSION, primary_key=["k"]
    )
    df = dt.get_dataframe()
    assert captured == [csv_url]
    assert len(df) == 1

    bad_url = "https://docs.google.com/spreadsheets/d/abc123/view"
    dt_bad = GoogleSheetsDataTable(
        "gs", bad_url, TableTypes.DIMENSION, primary_key=["k"]
    )
    with pytest.raises(ZillionException, match="Unsupported google docs URL"):
        dt_bad.get_dataframe()


def test_join_search_optimizations_cache_and_criteria_limits_fallback(tmp_path):
    """Verify missing_grain filtering, reachability fail-fast, 1-dim BFS fast
    path, multi-dim bitmask branch-and-bound, cache copy isolation, and
    criteria_limits fallback when the shortest join is ineligible."""
    db_path = tmp_path / "join_opt.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE fact (id INTEGER PRIMARY KEY, a_id INTEGER, b_id INTEGER, c_id INTEGER, metric_val REAL)"
        )
        conn.execute(
            "CREATE TABLE dim_a (a_id INTEGER PRIMARY KEY, a_name TEXT, shared_dim TEXT)"
        )
        conn.execute(
            "CREATE TABLE dim_b (b_id INTEGER PRIMARY KEY, b_name TEXT, shared_dim TEXT, c_id INTEGER)"
        )
        conn.execute(
            "CREATE TABLE dim_c (c_id INTEGER PRIMARY KEY, c_name TEXT, b_name TEXT)"
        )
        conn.execute(
            "CREATE TABLE dim_unlinked (u_id INTEGER PRIMARY KEY, u_name TEXT)"
        )

    ds_cfg = {
        "connect": f"sqlite:///{db_path}",
        "tables": {
            "main.fact": {
                "type": TableTypes.METRIC,
                "create_fields": True,
                "primary_key": ["id"],
                "columns": {
                    "id": {"fields": ["id"]},
                    "a_id": {"fields": ["a_id"]},
                    "b_id": {"fields": ["b_id"]},
                    "c_id": {"fields": ["c_id"]},
                    "metric_val": {"fields": ["metric_val"]},
                },
            },
            "main.dim_a": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["a_id"],
                "criteria_limits": [["a_name", "=", "restricted"]],
                "columns": {
                    "a_id": {"fields": ["a_id"]},
                    "a_name": {"fields": ["a_name"]},
                    "shared_dim": {"fields": ["shared_dim"]},
                },
            },
            "main.dim_b": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["b_id"],
                "parent": "main.dim_c",
                "columns": {
                    "b_id": {"fields": ["b_id"]},
                    "b_name": {"fields": ["b_name"]},
                    "shared_dim": {"fields": ["shared_dim"]},
                    "c_id": {"fields": ["c_id"]},
                },
            },
            "main.dim_c": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["c_id"],
                "columns": {
                    "c_id": {"fields": ["c_id"]},
                    "c_name": {"fields": ["c_name"]},
                    "b_name": {"fields": ["b_name"]},
                },
            },
            "main.dim_unlinked": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["u_id"],
                "columns": {
                    "u_id": {"fields": ["u_id"]},
                    "u_name": {"fields": ["u_name"]},
                },
            },
        },
    }
    wh = Warehouse(config={"datasources": {"ds": ds_cfg}})
    ds = wh.get_datasource("ds")
    fact = ds.get_table("main.fact")

    # Reachability fail-fast returns None for unreachable dimension
    assert ds.get_possible_joins(fact, {"a_id", "u_name"}) is None

    # 1-missing-dimension BFS fast path: a_id is already on fact, only c_name missing
    joins_1 = ds.get_possible_joins(fact, {"a_id", "c_name"})
    assert joins_1 and len(joins_1) == 1
    j1 = next(iter(joins_1))
    assert list(j1.table_names) == ["main.fact", "main.dim_c"]

    # Cache hit returns independent copy
    j1.field_map["mutated"] = None
    joins_1_again = ds.get_possible_joins(fact, {"a_id", "c_name"})
    assert "mutated" not in next(iter(joins_1_again)).field_map

    # Multi-dimension optimal set cover: dim_c covers BOTH c_name and b_name (2 tables total vs 3)
    joins_2 = ds.get_possible_joins(fact, {"b_name", "c_name"})
    j2 = next(iter(joins_2))
    assert list(j2.table_names) == ["main.fact", "main.dim_c"]

    # Criteria limits fallback: shared_dim is on dim_a (restricted) and dim_b (unrestricted).
    # Without matching criteria for dim_a, table-set search falls back to dim_b!
    ts = wh.get_metric_table_set(
        "metric_val", {"shared_dim"}, {"shared_dim"}, criteria=[]
    )
    assert "main.dim_b" in ts.join.table_names
    assert "main.dim_a" not in ts.join.table_names

    # FieldManager cache invalidates when adding a metric on a child DataSource
    assert "new_metric" not in wh.get_metrics()
    ds.add_metric(Metric("new_metric", "Integer"))
    assert "new_metric" in wh.get_metrics()


def test_load_zillion_config_invalid_bool_raises(monkeypatch):
    monkeypatch.setenv("ZILLION_DEBUG", "not_a_bool")
    with pytest.raises(ValueError, match="Invalid boolean value"):
        load_zillion_config()


def test_criteria_conversions_validation_and_composite_sqla_expr():
    from marshmallow.exceptions import ValidationError
    from sqlalchemy.dialects import mysql as sa_mysql
    from sqlalchemy.dialects import postgresql as sa_pg
    from sqlalchemy.dialects import sqlite as sa_sqlite
    from zillion.configs import is_valid_datasource_criteria_conversions
    from zillion.dialects.mysql import MySQLDialectDateConversions
    from zillion.dialects.postgresql import PostgreSQLDialectDateConversions
    from zillion.dialects.sqlite import SQLiteDialectDateConversions
    from zillion.report import DataSourceQuery
    from zillion.sql_utils import get_sqla_criterion_expr, sqla_compile

    # Invalid composite conversion configs must raise ValidationError
    with pytest.raises(ValidationError):
        is_valid_datasource_criteria_conversions({"!=": [["or", []]]})
    with pytest.raises(ValidationError):
        is_valid_datasource_criteria_conversions({"!=": [["not", [["bad_op", "x"]]]]})

    # Composite "not" and negate=True in get_sqla_criterion_expr
    col = sa.Table("events", sa.MetaData(), sa.Column("created_at", sa.DateTime)).c.created_at
    not_expr = get_sqla_criterion_expr(
        col,
        ("created_at", "not", [("created_at", ">=", "2020-01-01"), ("created_at", "<", "2020-01-02")]),
    )
    not_sql = sqla_compile(not_expr)
    assert "NOT (" in not_sql and " AND " in not_sql

    negated_or = get_sqla_criterion_expr(
        col,
        ("created_at", "or", [("created_at", "<", "2020-01-01"), ("created_at", ">=", "2020-01-02")]),
        negate=True,
    )
    neg_or_sql = sqla_compile(negated_or)
    assert "NOT (" in neg_or_sql and " OR " in neg_or_sql

    # Compile all 5 date parts (year, month, date, hour, minute) across mysql, postgresql, sqlite
    fake_field = type("F", (), {"name": "created_at"})()
    dummy_q = DataSourceQuery.__new__(DataSourceQuery)
    for cls, dialect in [
        (MySQLDialectDateConversions, sa_mysql.dialect()),
        (PostgreSQLDialectDateConversions, sa_pg.dialect()),
        (SQLiteDialectDateConversions, sa_sqlite.dialect()),
    ]:
        for getter, val_neq, val_nb in [
            (cls.get_year_criteria_conversions, "2020", ["2019", "2020"]),
            (cls.get_month_criteria_conversions, "2020-04", ["2020-03", "2020-04"]),
            (cls.get_date_criteria_conversions, "2020-04-30", ["2020-04-29", "2020-04-30"]),
            (
                cls.get_hour_criteria_conversions,
                "2020-04-30 21:00:00",
                ["2020-04-30 20:00:00", "2020-04-30 21:00:00"],
            ),
            (
                cls.get_minute_criteria_conversions,
                "2020-04-30 21:05:00",
                ["2020-04-30 21:04:00", "2020-04-30 21:05:00"],
            ),
        ]:
            convs = getter()
            assert is_valid_datasource_criteria_conversions(convs) is True
            for op, val in [("!=", val_neq), ("not between", val_nb)]:
                converted = dummy_q._convert_criteria(fake_field, convs[op], val)
                expr = get_sqla_criterion_expr(col, converted[0])
                sql = str(
                    expr.compile(dialect=dialect, compile_kwargs={"literal_binds": True})
                )
                assert " OR " in sql and "<" in sql and ">=" in sql


def test_adhoc_datatable_to_sql_chunks_executemany_batches(tmp_path):
    db_path = tmp_path / "chunk_count.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    df = pd.DataFrame(
        {"k": [1, 2, 3, 4, 5], "v": [10, 20, 30, 40, 50]}
    ).set_index("k")
    dt = AdHocDataTable(
        "chunk_tbl",
        df,
        TableTypes.METRIC,
        primary_key=["k"],
        if_exists=IfExistsModes.REPLACE,
        schema="main",
    )

    batch_sizes = []
    orig_connect = engine.connect

    class SpyCursor:
        def __init__(self, inner):
            self._inner = inner

        def executemany(self, sql, data):
            batch_sizes.append(len(data))
            return self._inner.executemany(sql, data)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    class SpyRawConn:
        def __init__(self, inner):
            self._inner = inner

        def cursor(self):
            return SpyCursor(self._inner.cursor())

        def __getattr__(self, name):
            return getattr(self._inner, name)

    class SpyConn:
        def __init__(self, inner):
            self._inner = inner
            self.connection = SpyRawConn(inner.connection)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return self._inner.__exit__(*args)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    engine.connect = lambda *a, **kw: SpyConn(orig_connect(*a, **kw))
    try:
        dt.to_sql(engine, chunksize=2)
    finally:
        engine.connect = orig_connect

    assert batch_sizes == [2, 2, 1]


def test_join_search_multi_branch_set_cover_pruned_dfs_and_incomplete_dims(tmp_path):
    """Test multi-join orthogonal combination via branch-and-bound, DFS stopping
    at the first table providing a dimension, incomplete_dimensions pruning at
    step 0, and _eliminate_redundant_joins PK preference & other_join skip."""
    db_path = tmp_path / "complex_joins.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE fact ("
            "  id INTEGER PRIMARY KEY, a_id INTEGER, hub_id INTEGER, "
            "  alt_b_id INTEGER, alt_c_id INTEGER, bad_id INTEGER, good_id INTEGER, m REAL)"
        )
        conn.execute("CREATE TABLE dim_a (a_id INTEGER PRIMARY KEY, d1 TEXT)")
        conn.execute(
            "CREATE TABLE dim_hub (hub_id INTEGER PRIMARY KEY, d2 TEXT, d3_id INTEGER)"
        )
        conn.execute("CREATE TABLE dim_d3 (d3_id INTEGER PRIMARY KEY, d3 TEXT, d2 TEXT)")
        conn.execute("CREATE TABLE dim_alt_b (alt_b_id INTEGER PRIMARY KEY, d2 TEXT)")
        conn.execute("CREATE TABLE dim_alt_c (alt_c_id INTEGER PRIMARY KEY, d3 TEXT)")
        conn.execute(
            "CREATE TABLE dim_bad (bad_id INTEGER PRIMARY KEY, inc_dim TEXT, deep_id INTEGER)"
        )
        conn.execute(
            "CREATE TABLE dim_deep (deep_id INTEGER PRIMARY KEY, inc_dim TEXT)"
        )
        conn.execute("CREATE TABLE dim_good (good_id INTEGER PRIMARY KEY, inc_dim TEXT)")
        # PK-matching parent table vs non-PK alt table for _eliminate_redundant_joins
        conn.execute(
            "CREATE TABLE fact_pk_dim (id INTEGER PRIMARY KEY, pk_dim TEXT)"
        )
        conn.execute(
            "CREATE TABLE fact_alt_dim (a_id INTEGER PRIMARY KEY, pk_dim TEXT)"
        )

    ds_cfg = {
        "connect": f"sqlite:///{db_path}",
        "tables": {
            "main.fact": {
                "type": TableTypes.METRIC,
                "create_fields": True,
                "primary_key": ["id"],
                "incomplete_dimensions": ["bad_id"],
                "columns": {
                    "id": {"fields": ["id"]},
                    "a_id": {"fields": ["a_id"]},
                    "hub_id": {"fields": ["hub_id"]},
                    "alt_b_id": {"fields": ["alt_b_id"]},
                    "alt_c_id": {"fields": ["alt_c_id"]},
                    "bad_id": {"fields": ["bad_id"]},
                    "good_id": {"fields": ["good_id"]},
                    "m": {"fields": ["m"]},
                },
            },
            "main.dim_a": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["a_id"],
                "columns": {"a_id": {"fields": ["a_id"]}, "d1": {"fields": ["d1"]}},
            },
            "main.dim_hub": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["hub_id"],
                "parent": "main.dim_d3",
                "columns": {
                    "hub_id": {"fields": ["hub_id"]},
                    "d2": {"fields": ["d2"]},
                    "d3_id": {"fields": ["d3_id"]},
                },
            },
            "main.dim_d3": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["d3_id"],
                "columns": {
                    "d3_id": {"fields": ["d3_id"]},
                    "d3": {"fields": ["d3"]},
                    "d2": {"fields": ["d2"]},
                },
            },
            "main.dim_alt_b": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["alt_b_id"],
                "columns": {
                    "alt_b_id": {"fields": ["alt_b_id"]},
                    "d2": {"fields": ["d2"]},
                },
            },
            "main.dim_alt_c": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["alt_c_id"],
                "columns": {
                    "alt_c_id": {"fields": ["alt_c_id"]},
                    "d3": {"fields": ["d3"]},
                },
            },
            "main.dim_bad": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["bad_id"],
                "parent": "main.dim_deep",
                "columns": {
                    "bad_id": {"fields": ["bad_id"]},
                    "inc_dim": {"fields": ["inc_dim"]},
                    "deep_id": {"fields": ["deep_id"]},
                },
            },
            "main.dim_deep": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["deep_id"],
                "columns": {
                    "deep_id": {"fields": ["deep_id"]},
                    "inc_dim": {"fields": ["inc_dim"]},
                },
            },
            "main.dim_good": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["good_id"],
                "columns": {
                    "good_id": {"fields": ["good_id"]},
                    "inc_dim": {"fields": ["inc_dim"]},
                },
            },
            "main.fact_pk_dim": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["id"],
                "columns": {
                    "id": {"fields": ["id"]},
                    "pk_dim": {"fields": ["pk_dim"]},
                },
            },
            "main.fact_alt_dim": {
                "type": TableTypes.DIMENSION,
                "create_fields": True,
                "primary_key": ["a_id"],
                "columns": {
                    "a_id": {"fields": ["a_id"]},
                    "pk_dim": {"fields": ["pk_dim"]},
                },
            },
        },
    }
    wh = Warehouse(config={"datasources": {"ds": ds_cfg}})
    ds = wh.get_datasource("ds")
    fact = ds.get_table("main.fact")

    # 1. Pruned DFS stops at dim_hub for d2 and does NOT continue to dim_d3
    d2_joins = ds._find_joins_to_dimension(fact, "d2")
    d2_paths = {tuple(j.table_names) for j in d2_joins}
    assert ("main.fact", "main.dim_hub") in d2_paths
    assert ("main.fact", "main.dim_hub", "main.dim_d3") not in d2_paths

    # 2. incomplete_dimensions skips dim_bad (and dim_deep) at step 0, chooses dim_good
    inc_joins = ds._find_joins_to_dimension(fact, "inc_dim")
    assert {tuple(j.table_names) for j in inc_joins} == {
        ("main.fact", "main.dim_good")
    }

    # 3. Orthogonal multi-join set cover: {d1, d2, d3} requires dim_a (required)
    # plus either (dim_hub -> dim_d3) OR (dim_alt_b + dim_alt_c), both 5 tables
    # total with pk_dim. Equal-table-count tie-breaking prefers the parent
    # dimension chain (dim_hub -> dim_d3, fewer metric->dimension attachments)
    # over separate fact-grain dimension branches (dim_alt_b + dim_alt_c), and
    # prefers fact_pk_dim (same PK as fact) over fact_alt_dim.
    combo = ds.get_possible_joins(fact, {"d1", "d2", "d3", "pk_dim"})
    assert combo and len(combo) == 1
    chosen_join = next(iter(combo))
    assert "main.dim_a" in chosen_join.table_names
    assert "main.fact_pk_dim" in chosen_join.table_names
    assert "main.fact_alt_dim" not in chosen_join.table_names
    assert "main.dim_hub" in chosen_join.table_names
    assert "main.dim_d3" in chosen_join.table_names
    assert "main.dim_alt_b" not in chosen_join.table_names
    assert "main.dim_alt_c" not in chosen_join.table_names
    assert {"d1", "d2", "d3", "pk_dim"}.issubset(chosen_join.field_map.keys())
    assert len(chosen_join.table_names) == 5

    # 4. return_all_candidates=True also orders tied equal-table-count plans
    # with the consolidated dim_hub -> dim_d3 chain ahead of dim_alt_b + dim_alt_c.
    all_candidates = list(
        ds.get_possible_joins(
            fact, {"d1", "d2", "d3", "pk_dim"}, return_all_candidates=True
        ).keys()
    )
    assert len(all_candidates) >= 2
    assert {"main.dim_hub", "main.dim_d3"}.issubset(all_candidates[0].table_names)

    # 5. Order-independence: even if dim_alt_b/dim_alt_c are defined before
    # dim_hub/dim_d3, the consolidated parent chain still wins (both for the
    # multi-branch grain and the 3-table {"d2", "d3"} tie).
    ds_cfg_reordered = copy.deepcopy(ds_cfg)
    reordered_tables = {}
    for k in (
        "main.fact",
        "main.dim_alt_b",
        "main.dim_alt_c",
        "main.dim_hub",
        "main.dim_d3",
        "main.dim_a",
        "main.dim_bad",
        "main.dim_deep",
        "main.dim_good",
        "main.fact_pk_dim",
        "main.fact_alt_dim",
    ):
        reordered_tables[k] = ds_cfg_reordered["tables"][k]
    ds_cfg_reordered["tables"] = reordered_tables
    ds_reordered = Warehouse(config={"datasources": {"ds": ds_cfg_reordered}}).get_datasource("ds")
    fact_reordered = ds_reordered.get_table("main.fact")
    for grain in ({"d1", "d2", "d3", "pk_dim"}, {"d2", "d3"}):
        chosen_reordered = next(iter(ds_reordered.get_possible_joins(fact_reordered, grain)))
        assert "main.dim_hub" in chosen_reordered.table_names
        assert "main.dim_d3" in chosen_reordered.table_names
        assert "main.dim_alt_b" not in chosen_reordered.table_names
        assert "main.dim_alt_c" not in chosen_reordered.table_names

    # 6. Explicit joined-table priority (including negative priority) overrides
    # structural tie-breaking in both multi-dim set cover and 1-dim BFS.
    ds_cfg_prio = copy.deepcopy(ds_cfg)
    ds_cfg_prio["tables"]["main.dim_alt_b"]["priority"] = -1
    ds_cfg_prio["tables"]["main.dim_alt_c"]["priority"] = 0
    wh_prio = Warehouse(config={"datasources": {"ds": ds_cfg_prio}})
    ds_prio = wh_prio.get_datasource("ds")
    fact_prio = ds_prio.get_table("main.fact")

    for grain, expected_len in (({"d1", "d2", "d3", "pk_dim"}, 5), ({"d2", "d3"}, 3)):
        chosen_prio = next(iter(ds_prio.get_possible_joins(fact_prio, grain)))
        assert len(chosen_prio.table_names) == expected_len
        assert "main.dim_alt_b" in chosen_prio.table_names
        assert "main.dim_alt_c" in chosen_prio.table_names
        assert "main.dim_hub" not in chosen_prio.table_names

    single_dim_prio = ds_prio.get_possible_joins(fact_prio, {"d2"})
    assert list(next(iter(single_dim_prio)).table_names) == [
        "main.fact",
        "main.dim_alt_b",
    ]


def test_priority_short_circuit_early_criteria_limits_and_cache_invalidation(
    tmp_path, monkeypatch
):
    """Verify ds_priority short-circuiting, table priority short-circuiting,
    direct-table short-circuiting, early criteria_limits skip, weighting check
    table-field caching, and FieldManager cache invalidation."""
    import zillion.warehouse as wh_mod

    db_path = tmp_path / "prio.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE t_p0_limit (id INTEGER PRIMARY KEY, d_id INTEGER, m REAL, m2 REAL, w INTEGER)"
        )
        conn.execute(
            "CREATE TABLE t_p1_direct (id INTEGER PRIMARY KEY, d_name TEXT, m REAL, m2 REAL, w INTEGER)"
        )
        conn.execute(
            "CREATE TABLE t_p1_join (id INTEGER PRIMARY KEY, d_id INTEGER, m REAL, m2 REAL, w INTEGER)"
        )
        conn.execute(
            "CREATE TABLE t_p2_join (id INTEGER PRIMARY KEY, d_id INTEGER, m REAL, m2 REAL, w INTEGER)"
        )
        conn.execute("CREATE TABLE dim_d (d_id INTEGER PRIMARY KEY, d_name TEXT)")

    def make_ds_cfg():
        return {
            "connect": f"sqlite:///{db_path}",
            "metrics": [
                {
                    "name": "m",
                    "type": "Float",
                    "aggregation": "mean",
                    "weighting_metric": "w",
                },
                {
                    "name": "m2",
                    "type": "Float",
                    "aggregation": "mean",
                    "weighting_metric": "w",
                },
                {"name": "w", "type": "Integer", "aggregation": "sum"},
            ],
            "tables": {
                "main.t_p0_limit": {
                    "type": TableTypes.METRIC,
                    "priority": 0,
                    "create_fields": True,
                    "primary_key": ["id"],
                    "criteria_limits": [["d_name", "=", "special"]],
                    "columns": {
                        "id": {"fields": ["id"]},
                        "d_id": {"fields": ["d_id"]},
                        "m": {"fields": ["m"]},
                        "m2": {"fields": ["m2"]},
                        "w": {"fields": ["w"]},
                    },
                },
                "main.t_p1_direct": {
                    "type": TableTypes.METRIC,
                    "priority": 1,
                    "create_fields": True,
                    "primary_key": ["id"],
                    "columns": {
                        "id": {"fields": ["id"]},
                        "d_name": {"fields": ["d_name"]},
                        "m": {"fields": ["m"]},
                        "m2": {"fields": ["m2"]},
                        "w": {"fields": ["w"]},
                    },
                },
                "main.t_p1_join": {
                    "type": TableTypes.METRIC,
                    "priority": 1,
                    "create_fields": True,
                    "primary_key": ["id"],
                    "columns": {
                        "id": {"fields": ["id"]},
                        "d_id": {"fields": ["d_id"]},
                        "m": {"fields": ["m"]},
                        "m2": {"fields": ["m2"]},
                        "w": {"fields": ["w"]},
                    },
                },
                "main.t_p2_join": {
                    "type": TableTypes.METRIC,
                    "priority": 2,
                    "create_fields": True,
                    "primary_key": ["id"],
                    "columns": {
                        "id": {"fields": ["id"]},
                        "d_id": {"fields": ["d_id"]},
                        "m": {"fields": ["m"]},
                        "m2": {"fields": ["m2"]},
                        "w": {"fields": ["w"]},
                    },
                },
                "main.dim_d": {
                    "type": TableTypes.DIMENSION,
                    "create_fields": True,
                    "primary_key": ["d_id"],
                    "columns": {
                        "d_id": {"fields": ["d_id"]},
                        "d_name": {"fields": ["d_name"]},
                    },
                },
            },
        }

    wh = Warehouse(
        config={"datasources": {"ds_high": make_ds_cfg(), "ds_low": make_ds_cfg()}},
        ds_priority=["ds_high", "ds_low"],
    )
    ds_high = wh.get_datasource("ds_high")
    ds_low = wh.get_datasource("ds_low")

    high_join_calls = []
    low_search_calls = []
    orig_high_gpj = ds_high.get_possible_joins
    orig_low_fpts = ds_low.find_possible_table_sets

    def spy_high_gpj(table, *args, **kwargs):
        high_join_calls.append(table.fullname)
        return orig_high_gpj(table, *args, **kwargs)

    def spy_low_fpts(*args, **kwargs):
        low_search_calls.append(True)
        return orig_low_fpts(*args, **kwargs)

    monkeypatch.setattr(ds_high, "get_possible_joins", spy_high_gpj)
    monkeypatch.setattr(ds_low, "find_possible_table_sets", spy_low_fpts)

    # Without criteria:
    # - t_p0_limit is skipped early BEFORE get_possible_joins
    # - t_p1_direct covers grain directly, short-circuiting t_p1_join and t_p2_join
    # - ds_low is never searched because ds_high succeeded
    ts = wh.get_metric_table_set("m", {"d_name"}, {"d_name"}, criteria=[])
    assert ts.datasource.name == "ds_high"
    assert ts.ds_table.fullname == "main.t_p1_direct"
    assert high_join_calls == []
    assert low_search_calls == []

    # Weighting integrity check scans get_table_fields at most once per table even
    # with 2 weighted metrics (m and m2) across 4 tables per datasource (8 total)
    tf_calls = []
    orig_gtf = wh_mod.get_table_fields

    def spy_gtf(table):
        tf_calls.append(table.fullname)
        return orig_gtf(table)

    monkeypatch.setattr(wh_mod, "get_table_fields", spy_gtf)
    assert wh._check_weighting_metrics() == []
    assert len(tf_calls) == 8

    # FieldManager cache invalidates on add_dimension, remove_datasource, add_datasource
    assert "extra_dim" not in wh.get_dimensions()
    ds_low.add_dimension(Dimension("extra_dim", "String(16)"))
    assert "extra_dim" in wh.get_dimensions()
    wh.remove_datasource(ds_low, skip_integrity_checks=True)
    assert "extra_dim" not in wh.get_dimensions()
    wh.add_datasource(ds_low, skip_integrity_checks=True)
    assert "extra_dim" in wh.get_dimensions()

