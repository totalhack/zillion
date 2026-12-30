import pytest
import threading
from types import SimpleNamespace
import zillion.report as report_module

import pandas as pd

from .test_utils import *
from zillion.configs import zillion_config
from zillion.core import *
from zillion.field import Metric
from zillion.report import ROLLUP_INDEX_LABEL


def _make_prefix_analysis_query(
    prefixed_cost,
    unprefixed_cost,
    dialect_name="mysql",
    prefixed_plan=None,
    unprefixed_plan=None,
):
    query = report_module.DataSourceQuery.__new__(report_module.DataSourceQuery)
    prefixed_select = object()
    unprefixed_select = object()
    cost_calls = []
    kill_checks = []

    query.select = prefixed_select
    query._select_without_prefix = unprefixed_select
    query._query_prefix = "STRAIGHT_JOIN"
    query._state = ExecutionState.READY
    query.get_dialect_name = lambda: dialect_name
    query._raise_if_killed = lambda: kill_checks.append(True)

    def fake_get_query_cost(select):
        cost_calls.append(select)
        if select is prefixed_select:
            query._query_cost_plan = prefixed_plan
            return prefixed_cost
        if select is unprefixed_select:
            query._query_cost_plan = unprefixed_plan
            return unprefixed_cost
        raise AssertionError("Unexpected select passed to _get_query_cost")

    query._get_query_cost = fake_get_query_cost
    return query, prefixed_select, unprefixed_select, cost_calls, kill_checks


@pytest.fixture
def prefix_analysis_plans():
    prefixed_plan = {
        "query_block": {
            "cost_info": {"query_cost": "1000000"},
            "grouping_operation": {
                "nested_loop": [
                    {
                        "table": {
                            "table_name": "facts",
                            "access_type": "range",
                            "used_key_parts": ["created_at"],
                            "attached_condition": (
                                " ((`sample`.`facts`.`created_at` "
                                ">= '2026-01-01 13:30:00'))"
                            ),
                        }
                    },
                    {"table": {"table_name": "accounts", "access_type": "eq_ref"}},
                ]
            },
        }
    }
    unprefixed_plan = {
        "query_block": {
            "cost_info": {"query_cost": "1000"},
            "grouping_operation": {
                "nested_loop": [
                    {
                        "table": {
                            "table_name": "accounts",
                            "access_type": "index",
                            "filtered": "90.32",
                        }
                    },
                    {"table": {"table_name": "attributes", "access_type": "ref"}},
                    {"table": {"table_name": "facts", "access_type": "eq_ref"}},
                ]
            },
        }
    }
    return prefixed_plan, unprefixed_plan


def test_basic_report(wh):
    metrics = ["revenue", "main_sales_quantity"]
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    row_filters = [("revenue", ">", 11)]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_none_criteria(wh):
    metrics = ["revenue"]
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("partner_name", "=", None)]
    result = wh_execute(wh, locals())
    assert result and result.rowcount == 0
    info(result.df)


def test_report_invalid_criteria_value(wh):
    metrics = ["revenue"]
    dimensions = ["partner_name"]
    criteria = [("partner_name", "=", "XYZ")]
    with pytest.raises(InvalidDimensionValueException):
        result = wh_execute(wh, locals())


def test_report_criteria_values_from_callable(wh):
    field = wh.get_field("partner_name")
    field.values = "zillion.field.values_from_db"

    conn = zillion_engine.connect()
    try:
        conn.execute(
            DimensionValues.insert(),
            name="partner_name",
            warehouse_id=0,
            values=json.dumps(["Partner A", "Partner B", "Partner C", "XYZ"]),
        )
    except sa.exc.IntegrityError:
        pass
    finally:
        conn.close()

    metrics = ["revenue"]
    dimensions = ["partner_name"]
    criteria = [("partner_name", "=", "ABC")]
    with pytest.raises(InvalidDimensionValueException):
        result = wh_execute(wh, locals())

    # This is added as an acceptable value in the list returned
    # by get_partner_name_values, but isn't an actual partner value
    criteria = [("partner_name", "=", "XYZ")]
    result = wh_execute(wh, locals())
    assert len(result.df) == 0

    # Should allow comparing to lists of values
    criteria = [("partner_name", "in", ["Partner A", "XYZ"])]
    result = wh_execute(wh, locals())
    assert len(result.df) == 1

    criteria = [("partner_name", "in", ["ABC"])]
    with pytest.raises(InvalidDimensionValueException):
        result = wh_execute(wh, locals())

    # NULL comparisons should be allowed
    criteria = [("partner_name", "=", None)]
    result = wh_execute(wh, locals())
    assert len(result.df) == 0


def test_report_sequential_timeout(wh):
    metrics = ["adhoc_metric", "revenue"]
    dimensions = ["partner_name"]
    adhoc_ds = get_adhoc_datasource(size=1e6, name="adhoc_large_db", reuse=True)
    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_MODE=DataSourceQueryModes.SEQUENTIAL,
            DATASOURCE_QUERY_TIMEOUT=1e-2,
        )
    ):
        with pytest.raises(DataSourceQueryTimeoutException):
            result = wh.execute(
                metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
            )


def test_report_multithreaded_timeout(wh):
    metrics = ["adhoc_metric", "revenue"]
    dimensions = ["partner_name"]
    adhoc_ds = get_adhoc_datasource(size=1e6, name="adhoc_large_db", reuse=True)
    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_MODE=DataSourceQueryModes.MULTITHREAD,
            DATASOURCE_QUERY_TIMEOUT=1e-2,
        )
    ):
        with pytest.raises(DataSourceQueryTimeoutException):
            result = wh.execute(
                metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
            )


def test_report_one_worker(wh):
    metrics = ["sales", "revenue", "leads"]
    dimensions = ["partner_name"]
    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_MODE=DataSourceQueryModes.MULTITHREAD,
            DATASOURCE_QUERY_WORKERS=1,
        )
    ):
        result = wh_execute(wh, locals())


@pytest.mark.longrun
def test_report_reuse_after_timeout(wh):
    metrics = ["adhoc_metric", "revenue"]
    dimensions = ["partner_name"]
    adhoc_ds = get_adhoc_datasource(size=1e6, name="adhoc_large_db", reuse=True)
    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_MODE=DataSourceQueryModes.SEQUENTIAL,
            DATASOURCE_QUERY_TIMEOUT=1e-2,
        )
    ):
        report = Report(
            wh, metrics=metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
        )
        with pytest.raises(DataSourceQueryTimeoutException):
            result = report.execute()

    result = report.execute()
    assert result
    info(result.df)


def test_report_kill(wh):
    metrics = ["adhoc_metric", "revenue"]
    dimensions = ["partner_name"]
    adhoc_ds = get_adhoc_datasource(size=1e6, name="adhoc_large_db", reuse=True)
    t = None

    try:
        report = Report(
            wh, metrics=metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
        )

        t = threading.Timer(0.1, report.kill, kwargs=dict(raise_if_failed=True))
        t.start()
        with pytest.raises(ExecutionKilledException):
            result = report.execute()
    finally:
        if t:
            t.cancel()


def test_report_reuse_after_kill(wh):
    metrics = ["adhoc_metric", "revenue"]
    dimensions = ["partner_name"]
    criteria = [("partner_name", "like", "%zz%")]
    adhoc_ds = get_adhoc_datasource(size=1e6, name="adhoc_large_db", reuse=True)
    t = None

    try:
        report = Report(
            wh,
            metrics=metrics,
            dimensions=dimensions,
            criteria=criteria,
            adhoc_datasources=[adhoc_ds],
        )

        t = threading.Timer(0.01, report.kill)
        t.start()
        with pytest.raises(ExecutionKilledException):
            result = report.execute()
    finally:
        if t:
            t.cancel()

    result = report.execute()
    assert result
    info(result.df)


def test_report_timeout_then_kill(wh):
    metrics = ["adhoc_metric", "revenue"]
    dimensions = ["partner_name"]
    adhoc_ds = get_adhoc_datasource(size=1e6, name="adhoc_large_db", reuse=True)
    t = None

    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_MODE=DataSourceQueryModes.SEQUENTIAL,
            DATASOURCE_QUERY_TIMEOUT=1e-3,
        )
    ):
        report = Report(
            wh, metrics=metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
        )
        with pytest.raises(DataSourceQueryTimeoutException):
            result = report.execute()

    try:
        t = threading.Timer(0.1, report.kill)
        t.start()
        with pytest.raises(ExecutionKilledException):
            result = report.execute()
    finally:
        if t:
            t.cancel()


def test_impossible_report(wh):
    metrics = ["leads"]
    dimensions = ["sale_id"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())


def test_report_count_aggr(wh):
    metrics = ["leads", "lead_count", "lead_count_distinct"]
    dimensions = ["campaign_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_criteria_between(wh):
    metrics = ["leads"]
    dimensions = ["lead_id"]
    criteria = [("lead_id", "between", [1, 5])]

    result = wh_execute(wh, locals())
    assert result and result.rowcount > 0

    criteria = [("lead_id", "not between", [1, 10])]
    result = wh_execute(wh, locals())
    assert result.rowcount == 0


def test_report_criteria_in(wh):
    metrics = ["leads"]
    dimensions = ["date"]
    criteria = [("date", "in", ["2020-04-29", "2020-04-30"])]

    result = wh_execute(wh, locals())
    assert result

    criteria = [("date", "not in", ["2020-04-29", "2020-04-30"])]
    result = wh_execute(wh, locals())
    assert result.rowcount == 0

    criteria = [("date", "in", "2020-04-29, 2020-04-30")]
    result = wh_execute(wh, locals())
    assert result.rowcount == 0


def test_report_criteria_like(wh):
    metrics = ["leads"]
    dimensions = ["campaign_name"]
    criteria = [("campaign_name", "like", ["%1%", "%2%"])]
    result = wh_execute(wh, locals())
    info(result.df)
    assert result and result.rowcount == 5


def test_report_repeat_criteria(wh):
    metrics = ["rpl", "sales"]
    dimensions = ["date"]
    criteria = [("date", ">", "2020-04-29"), ("date", "<", "2020-05-01")]
    result = wh_execute(wh, locals())
    assert result and result.rowcount > 0
    info(result.df)


def test_report_between_date_criteria(wh):
    metrics = ["rpl", "sales"]
    dimensions = ["date"]
    criteria = [("date", "between", ["2020-04-29", "2020-05-01"])]
    result = wh_execute(wh, locals())
    assert result and result.rowcount > 0
    info(result.df)


def test_row_filter_single_dimension(wh):
    metrics = ["leads", "sales"]
    dimensions = ["month"]
    criteria = [["year", "=", "2020"]]
    rollup = RollupTypes.TOTALS
    row_filters = [["leads", ">", "10"]]
    result = wh_execute(wh, locals())
    info(result.df)


def test_row_filter_invalid_type(wh):
    metrics = ["leads", "sales"]
    dimensions = ["month"]
    criteria = [["year", "=", "2020"]]
    rollup = RollupTypes.TOTALS
    row_filters = [["leads", ">", "x"]]
    with pytest.raises(ZillionException):
        result = wh_execute(wh, locals())


def test_row_filter_formula_metric(wh):
    metrics = ["leads", "sales", "rpl"]
    dimensions = ["date"]
    criteria = [["year", "=", "2020"]]
    row_filters = [["rpl", ">", "500"]]
    result = wh_execute(wh, locals())
    info(result.df)
    assert result and result.rowcount == 0


def test_report_pivot(wh):
    metrics = ["revenue", "main_sales_quantity"]
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    row_filters = [("revenue", ">", 11)]
    rollup = RollupTypes.TOTALS
    pivot = ["partner_name"]
    limit = 3
    order_by = [("revenue", OrderByTypes.ASC)]
    result = wh_execute(wh, locals())
    assert result and result.df.loc["Campaign 1C"]["revenue"]["Partner C"] == 118.5
    info(result.df)


def test_report_order_by(wh):
    # Note: partner_name has custom sort setup in config
    metrics = ["revenue"]
    dimensions = ["partner_name", "lead_id"]
    order_by = [("partner_name", "desc"), ("lead_id", "asc")]
    result = wh_execute(wh, locals())
    assert result and result.df.reset_index()["partner_name"].values[-1] == "Partner C"
    info(result.df)


def test_report_order_by_only_dims(wh):
    # Note: partner_name has custom sort setup in config
    dimensions = ["partner_name", "campaign_name"]
    order_by = [("partner_name", "desc"), ("campaign_name", "asc")]
    result = wh_execute(wh, locals())
    assert result and result.df.reset_index()["partner_name"].values[-1] == "Partner C"
    info(result.df)


def test_report_order_by_custom_sort(wh):
    # Note: partner_name has custom sort setup in config
    metrics = ["revenue"]
    dimensions = ["partner_name", "campaign_name"]
    order_by = [("partner_name", "asc"), ("campaign_name", "asc")]
    limit = 4
    limit_first = False
    result = wh_execute(wh, locals())
    info(result.df)
    assert result.df.index[0][0] == "Partner C"


def test_report_custom_sort_no_order_by(wh):
    # Note: partner_name has custom sort setup in config
    metrics = ["revenue"]
    dimensions = ["partner_name", "campaign_name"]
    result = wh_execute(wh, locals())
    info(result.df)
    assert result.df.index[0][0] == "Partner C"


# TODO: this test data is no longer available!

# def test_report_custom_sort_conversion_field():
#     # TODO: put together a smaller dataset to test this
#     config = "https://raw.githubusercontent.com/totalhack/zillion-covid-19/master/zillion_covid_19/covid_warehouse.json"
#     wh = Warehouse(config=config)
#     metrics = ["cases"]
#     dimensions = ["month_name"]
#     result = wh_execute(wh, locals())
#     info(result.df)
#     assert result.df.index[0] == "January"


# def test_report_custom_sort_rollups(wh):
#     config = "https://raw.githubusercontent.com/totalhack/zillion-covid-19/master/zillion_covid_19/covid_warehouse.json"
#     wh = Warehouse(config=config)
#     metrics = ["cases"]
#     dimensions = ["day_name", "date"]
#     criteria = [("date", "between", ["2020-07-01", "2020-08-01"])]
#     rollup = RollupTypes.ALL
#     result = wh_execute(wh, locals())
#     assert result
#     assert result.df.reset_index()["date"].values[-1] == ROLLUP_INDEX_LABEL
#     assert result.df.reset_index()["date"].values[-2] == ROLLUP_INDEX_LABEL
#     assert result.df.reset_index()["day_name"].values[-1] == ROLLUP_INDEX_LABEL
#     assert result.df.reset_index()["day_name"].values[-2] == "Sunday"
#     info(result.df)


def test_report_limit(wh):
    metrics = ["revenue"]
    dimensions = ["lead_id"]
    limit = 2
    result = wh_execute(wh, locals())
    assert result and len(result.df) == 2
    info(result.df)


def test_report_limit_only_dims(wh):
    dimensions = ["partner_name", "campaign_name"]
    limit = 2
    result = wh_execute(wh, locals())
    assert result and len(result.df) == 2
    info(result.df)


def test_report_order_by_and_limit(wh):
    # Note: partner_name has custom sort setup in config
    metrics = ["revenue"]
    dimensions = ["partner_name", "lead_id"]
    order_by = [("partner_name", "desc"), ("lead_id", "asc")]
    limit = 1
    result = wh_execute(wh, locals())
    assert result and result.df.reset_index()["partner_name"].values[-1] == "Partner A"
    info(result.df)


def test_report_limit_first(wh):
    metrics = ["revenue"]
    dimensions = ["lead_id"]
    rollup = RollupTypes.TOTALS
    limit = 2
    limit_first = True
    result = wh_execute(wh, locals())
    assert result and len(result.df) == 3 and result.df["revenue"].values[-1] == 83.0
    info(result.df)


def test_report_df_display(wh):
    metrics = ["revenue", "main_sales_quantity"]
    dimensions = ["partner_name", "campaign_name"]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    assert result.df_display["Revenue"].any()
    info(result.df_display)


def test_report_df_display_no_dims(wh):
    metrics = ["revenue", "main_sales_quantity"]
    result = wh_execute(wh, locals())
    assert result
    assert result.df_display["Revenue"].any()
    info(result.df_display)


def test_report_df_display_no_metrics(wh):
    dimensions = ["partner_name", "campaign_name"]
    result = wh_execute(wh, locals())
    assert result
    assert result.df_display.reset_index()["Partner Name"].any()
    info(result.df_display)


def test_report_technical_ma(wh):
    metrics = ["revenue", "revenue_ma_5"]
    # TODO: it doesnt make sense to use these dimensions, but no date/time
    # dims have been added as of the time of creating this test.
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    row_filters = [("revenue_ma_5", ">", 82)]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result and len(result.df) == 3
    info(result.df)


def test_report_adhoc_technicals(wh):
    dim_groups = [["partner_name", "campaign_name", "sale_id"], ["sale_id"]]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.TOTALS

    technical_strings = [
        "mean(5, 1)",
        "sum(2)",
        "median(3)",
        "std(2)",
        "var(2)",
        "min(2)",
        "max(2)",
        "boll(2)",
        "diff(1)",
        "pct_change",
        "cumsum",
        "cummin",
        "cummax",
        "rank",
        "pct_rank",
    ]

    for tech in technical_strings:
        for mode in (TechnicalModes.GROUP, TechnicalModes.ALL):
            for dimensions in dim_groups:
                tech_str = tech + ":" + mode
                metrics = [
                    "revenue",
                    {
                        "formula": "{revenue}",
                        "technical": tech_str,
                        "name": "my_revenue_tech",
                    },
                ]
                result = wh_execute(wh, locals())
                assert result
                info("Technical: %s Mode: %s Dims: %s" % (tech_str, mode, dimensions))
                info(result.df)


def test_report_no_dimension_technical(wh):
    dimensions = None
    criteria = [("campaign_name", "!=", "Campaign 2B")]

    technical_strings = [
        "mean(5, 1)",
        "diff(1)",
        "pct_change",
        "boll(2)",
        "cumsum",
        "rank",
        "pct_rank",
    ]

    for tech in technical_strings:
        for mode in (TechnicalModes.GROUP, TechnicalModes.ALL):
            tech_str = tech + ":" + mode
            metrics = [
                "revenue",
                {
                    "formula": "{revenue}",
                    "technical": tech_str,
                    "name": "my_revenue_tech",
                },
            ]
            result = wh_execute(wh, locals())
            assert result
            info("Technical: %s Mode: %s" % (tech_str, mode))
            info(result.df)


def test_report_technical_formula_ma(wh):
    metrics = ["revenue", "rpl", "rpl_ma_5"]
    # TODO: it doesnt make sense to use these dimensions, but no date/time
    # dims have been added as of the time of creating this test.
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    row_filters = [("revenue", ">", 8)]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_technical_rolling_sum(wh):
    metrics = ["revenue", "revenue_sum_5"]
    # TODO: it doesnt make sense to use these dimensions, but no date/time
    # dims have been added as of the time of creating this test.
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_technical_cumsum(wh):
    metrics = ["revenue", "revenue_cumsum"]
    # TODO: it doesnt make sense to use these dimensions, but no date/time
    # dims have been added as of the time of creating this test.
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_technical_diff(wh):
    metrics = ["revenue", "revenue_diff"]
    # TODO: it doesnt make sense to use these dimensions, but no date/time
    # dims have been added as of the time of creating this test.
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_technical_pct_diff(wh):
    metrics = ["revenue", "revenue_pct_diff"]
    # TODO: it doesnt make sense to use these dimensions, but no date/time
    # dims have been added as of the time of creating this test.
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_technical_bollinger(wh):
    metrics = ["revenue", "revenue_boll_5"]
    # TODO: it doesnt make sense to use these dimensions, but no date/time
    # dims have been added as of the time of creating this test.
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)

    row = result.df.loc[("Partner A", "Campaign 2A")]
    assert row["revenue_boll_5"] == pytest.approx(82.5, rel=1e-3)
    assert row["revenue_boll_5_lower"] == pytest.approx(81.09, rel=1e-3)
    assert row["revenue_boll_5_upper"] == pytest.approx(83.91, rel=1e-3)

    result_display = result.df_display
    assert "Revenue Boll 5 Upper" in result_display.columns

    df = result.df

    # Find bollinger-related columns (case-insensitive)
    boll_cols = [c for c in df.columns if "boll" in str(c).lower()]
    assert boll_cols, "No bollinger columns found in result.df"
    assert len(boll_cols) >= 3

    # Ensure bollinger columns are numeric
    for c in boll_cols:
        assert pd.api.types.is_numeric_dtype(df[c]), f"{c} is not numeric"

    # For any row with at least three non-null boll values, validate ordering and symmetry
    for _, row in df.iterrows():
        vals = [(c, row[c]) for c in boll_cols if not pd.isna(row[c])]
        if len(vals) >= 3:
            # identify upper, middle, lower by value
            vals_sorted = sorted(vals, key=lambda x: x[1], reverse=True)
            upper_val = vals_sorted[0][1]
            middle_val = vals_sorted[1][1]
            lower_val = vals_sorted[2][1]

            assert upper_val > middle_val
            assert middle_val > lower_val

            # upper-middle should be approximately equal to middle-lower (symmetry)
            diff1 = upper_val - middle_val
            diff2 = middle_val - lower_val
            tol = max(1e-6, abs(middle_val) * 1e-6)
            assert abs(diff1 - diff2) <= tol

    # Also verify display DataFrame contains the human-friendly Bollinger column name
    assert any(
        "Revenue Boll" in str(c) and "Upper" in str(c)
        for c in result.df_display.columns
    )


def test_report_no_dimensions(wh):
    metrics = ["revenue", "main_sales_quantity"]
    criteria = [("campaign_name", "=", "Campaign 2B")]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_no_metrics(wh):
    metrics = []
    dimensions = ["partner_name", "campaign_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_null_criteria(wh):
    metrics = ["revenue"]
    dimensions = ["partner_name"]
    criteria = [("campaign_name", "!=", None)]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)

    # Test a conversion field
    criteria = [("month", "=", None)]
    result = wh_execute(wh, locals())
    assert result and result.rowcount == 0
    info(result.df)

    # Test a conversion field !=
    criteria = [("month", "!=", None)]
    result = wh_execute(wh, locals())
    assert result and result.rowcount > 0
    info(result.df)

    # Test a conversion field "in"
    criteria = [("month", "in", [None, "2020-04"])]
    result = wh_execute(wh, locals())
    assert result and result.rowcount > 0
    info(result.df)


def test_report_incomplete_dimensions(config):
    del config["datasources"]["testdb2"]
    metrics = ["sales"]
    dimensions = ["campaign_name"]
    table_config = config["datasources"]["testdb1"]["tables"]["main.sales"]

    # This should prevent it from joining back through the lead table,
    # thus preventing the report from running.
    table_config["incomplete_dimensions"] = ["lead_id"]
    wh = Warehouse(config=config)
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())

    table_config["incomplete_dimensions"] = ["xyz"]
    with pytest.raises(WarehouseException):
        wh = Warehouse(config=config)


def test_report_inactive_table(config):
    table_config = config["datasources"]["testdb1"]["tables"]["main.sales"]
    table_config["active"] = False
    del config["datasources"]["testdb2"]
    wh = Warehouse(config=config)
    metrics = ["revenue"]
    dimensions = ["partner_name"]
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())

    metrics = ["leads"]
    result = wh_execute(wh, locals())


def test_report_count_metric(wh):
    metrics = ["leads"]
    dimensions = ["campaign_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_alias_metric(wh):
    metrics = ["revenue_mean"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_alias_dimension(wh):
    metrics = ["revenue"]
    dimensions = ["lead_id"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_sibling_dimension(wh):
    metrics = ["revenue"]
    dimensions = ["partner_sibling_dim"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_multiple_queries(wh):
    metrics = ["revenue", "leads"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_formula_metric(wh):
    metrics = ["rpl", "revenue", "leads"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_formula_metric_divisor(wh):
    metrics = ["revenue_per_lead"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_nested_formula_metric(wh):
    metrics = ["rpl_squared", "rpl_unsquared", "rpl", "leads"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_ds_dimension_formula(wh):
    metrics = ["sales"]
    dimensions = ["revenue_decile"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_ds_metric_formula(wh):
    metrics = ["revenue", "revenue_ds"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_where_ds_formula(wh):
    metrics = ["sales"]
    criteria = [("revenue_decile", ">=", 0)]
    dimensions = ["campaign_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_metric_formula_with_dim(config):
    config["metrics"].append(
        {
            "name": "revenue_formula_with_dim",
            "aggregation": AggregationTypes.SUM,
            "formula": "1.0*{revenue}*IFNULL({campaign_name}, 0)",
        }
    )
    wh = Warehouse(config=config)
    metrics = ["revenue", "revenue_formula_with_dim"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_only_dimensions_ds_formula(wh):
    criteria = [("campaign_name_length", ">", 5)]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result.df.index.any()
    info(result.df)


def test_report_non_existent_metric(wh):
    metrics = ["sales1234"]
    dimensions = ["campaign_id"]
    with pytest.raises(InvalidFieldException):
        result = wh_execute(wh, locals())


def test_report_metric_required_grain(wh):
    metrics = ["revenue", "revenue_required_grain"]
    dimensions = ["campaign_id"]
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())

    dimensions = ["campaign_name"]
    result = wh_execute(wh, locals())
    assert result


def test_report_metric_formula_required_grain(wh):
    metrics = ["revenue", "revenue_per_lead_required_grain"]
    dimensions = ["campaign_id"]
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())


def test_report_metric_formula_field_required_grain(wh):
    metrics = ["revenue", "revenue_formula_required_grain"]
    dimensions = ["campaign_id"]
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())


def test_report_partial_grain(wh):
    metrics = ["revenue", "leads"]
    dimensions = ["sale_id"]
    allow_partial = True
    result = wh_execute(wh, locals())
    assert result and result.is_partial

    # Weighting fact can't meet grain
    metrics = ["revenue", "rps_lead_weighted"]
    result = wh_execute(wh, locals())
    assert result and result.is_partial

    # Part of formula can't meet grain
    metrics = ["revenue", "rpl"]
    result = wh_execute(wh, locals())
    info(result.df)
    assert result and result.is_partial

    # Only metric available can't meet grain
    metrics = ["leads"]
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())


def test_report_metric_ifnull(wh):
    metrics = ["revenue", "revenue_ifnull"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())


def test_report_weighted_formula_metric(wh):
    metrics = ["rpl_weighted", "rpl", "main_sales_quantity", "revenue", "leads"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    assert result.df.loc["Partner B"]["rpl"] == 9.5
    assert result.df.loc["Partner B"]["rpl_weighted"] == 9.5
    info(result.df)


def test_report_weighted_ds_metric_formula(wh):
    metrics = ["revenue_mean", "revenue_mean_ds_weighted"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_weighted_metric(wh):
    metrics = ["main_sales_quantity", "revenue_mean", "revenue", "leads"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)
    assert result.df.loc["Partner A"]["revenue_mean"] == 14.67


def test_report_multiple_weighted_metrics(wh):
    metrics = ["rpl_weighted", "rpl_lead_weighted", "rpl_lead_formula_weighted"]
    dimensions = ["partner_name"]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_repeat_weighted_metrics(wh):
    metrics = ["rpl_weighted", "revenue_mean"]
    dimensions = ["partner_name"]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_weighted_rollup(wh):
    metrics = ["main_sales_quantity", "revenue_mean", "leads"]
    dimensions = ["partner_name"]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)
    assert result.rollup_rows["revenue_mean"][0] == 17.08


def test_report_weighted_multi_rollup(wh):
    metrics = ["main_sales_quantity", "revenue_mean", "leads"]
    dimensions = ["partner_name", "campaign_name", "lead_id"]
    rollup = 2
    result = wh_execute(wh, locals())
    assert result
    info(result.df)
    test_row = result.df.loc["Partner A", ROLLUP_INDEX_LABEL, ROLLUP_INDEX_LABEL]
    assert test_row["revenue_mean"] == 14.67


def test_report_multi_dimension(wh):
    metrics = ["leads", "sales"]
    dimensions = ["partner_name", "lead_id"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_rollup(wh):
    metrics = ["revenue"]
    dimensions = ["partner_name", "campaign_name"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    info(result.df)
    revenue = result.rollup_rows.iloc[-1]["revenue"]
    revenue_sum = result.non_rollup_rows.sum()["revenue"]
    assert revenue == revenue_sum


def test_report_multi_rollup(wh):
    metrics = ["revenue"]
    dimensions = ["partner_name", "campaign_name", "lead_id"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = 3
    result = wh_execute(wh, locals())
    info(result.df)
    revenue = result.rollup_rows.iloc[-1]["revenue"]
    revenue_sum = result.non_rollup_rows.sum()["revenue"]
    assert revenue == revenue_sum


def test_report_all_rollup(wh):
    metrics = ["revenue"]
    dimensions = ["partner_name", "campaign_name", "lead_id"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = RollupTypes.ALL
    result = wh_execute(wh, locals())
    info(result.df)
    revenue = result.rollup_rows.iloc[-1]["revenue"]
    revenue_sum = result.non_rollup_rows.sum()["revenue"]
    assert revenue == revenue_sum


def test_report_rollup_order_null(wh):
    import numpy as np

    metrics = ["revenue", "leads"]
    dimensions = ["partner_name", "campaign_name", "lead_name"]
    rollup = RollupTypes.ALL
    result = wh_execute(wh, locals())
    info(result.df)
    revenue = result.rollup_rows.iloc[-1]["revenue"]
    revenue_sum = result.non_rollup_rows.sum()["revenue"]
    assert revenue == revenue_sum
    sub_df = result.df.loc["Partner C", "Campaign 1C"]
    assert np.isnan(sub_df.index[0])

    # Test with null not in last dimension
    dimensions = ["partner_name", "lead_name", "campaign_name"]
    result = wh_execute(wh, locals())
    info(result.df_display)
    revenue = result.rollup_rows.iloc[-1]["revenue"]
    revenue_sum = result.non_rollup_rows.sum()["revenue"]
    assert revenue == revenue_sum
    sub_df = result.df.loc["Partner C", np.nan]
    info(sub_df)
    assert sub_df.index[0] == "Campaign 1C"

    # Test single dimension case
    dimensions = ["lead_name"]
    result = wh_execute(wh, locals())
    info(result.df_display)
    revenue = result.rollup_rows.iloc[-1]["revenue"]
    revenue_sum = result.non_rollup_rows.sum()["revenue"]
    assert revenue == revenue_sum
    assert result.df.loc[np.nan]["leads"] == 1


def test_report_multi_rollup_pivot(wh):
    metrics = ["revenue"]
    dimensions = ["partner_name", "campaign_name", "lead_id"]
    criteria = [("campaign_name", "!=", "Campaign 2B")]
    rollup = 3
    pivot = ["campaign_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_adhoc_metric(wh):
    metrics = ["revenue", {"formula": "{revenue} > 3*{lead_id}", "name": "testmetric"}]
    dimensions = ["partner_name", "lead_id"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_adhoc_metric_display_name(wh):
    metrics = [
        "revenue",
        {
            "formula": "{revenue} > 3*{lead_id}",
            "name": "testmetric",
            "display_name": "Test Metric",
        },
    ]
    dimensions = ["partner_name", "lead_id"]
    result = wh_execute(wh, locals())
    assert result
    result = result.df_display
    assert "Test Metric" in result.columns


def test_report_adhoc_nested_metric(wh):
    metrics = [
        "revenue",
        "rpl_squared",
        {"formula": "{rpl_unsquared} > 10", "name": "testmetric"},
    ]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_adhoc_aggregation(wh):
    metrics = [
        "revenue",
        "rpl_lead_weighted",
        {"formula": "{rpl}", "name": "rpl_avg", "aggregation": "mean", "rounding": 2},
    ]
    dimensions = ["partner_name"]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_adhoc_weighting(wh):
    metrics = [
        "revenue",
        "rpl_lead_weighted",
        {
            "formula": "{revenue}/{leads}",
            "name": "rpl_w",
            "weighting_metric": "leads",
            "rounding": 2,
        },
    ]
    dimensions = ["partner_name"]
    rollup = RollupTypes.TOTALS
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_adhoc_dimension(wh):
    # Basic Ad Hoc
    metrics = ["revenue", "leads", "rpl_lead_weighted"]

    dimensions = [
        {"name": "partner_is_a", "formula": "({partner_name} = 'Partner A')"},
    ]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)

    # Ad Hoc with metrics - not allowed
    dimensions = [
        {"name": "adhoc_dim1_with_metric", "formula": "({leads} > 10)"},
    ]
    with pytest.raises(InvalidFieldException):
        result = wh_execute(wh, locals())

    # Metric validation vs baseline

    dimensions = ["partner_name", "campaign_name"]
    result = wh_execute(wh, locals())
    info(result.df)
    partner_a_rev = result.df.loc["Partner A"].sum()["revenue"]
    # Note: This happens to have an even number of leads so a simple mean works
    partner_a_rpl = result.df.loc["Partner A"].mean()["rpl_lead_weighted"]

    # Basic comparisons

    dimensions = [
        {"name": "partner_is_a", "formula": "({partner_name} = 'Partner A')"},
    ]
    result = wh_execute(wh, locals())
    info(result.df)
    assert result.df.loc[1]["revenue"] == partner_a_rev
    assert result.df.loc[1]["rpl_lead_weighted"] == partner_a_rpl

    dimensions = [
        {"name": "partner_is_a", "formula": "({partner_name} = 'Partner A')"},
        "campaign_name",
    ]
    result = wh_execute(wh, locals())
    info(result.df)
    assert result.df.loc[1].sum()["revenue"] == partner_a_rev
    assert result.df.loc[1].mean()["rpl_lead_weighted"] == partner_a_rpl

    # Rollup vs baseline

    rollup = RollupTypes.ALL
    result = wh_execute(wh, locals())
    info(result.df)
    assert result.rollup_rows.loc[1].sum()["revenue"] == partner_a_rev
    assert result.rollup_rows.loc[1].mean()["rpl_lead_weighted"] == partner_a_rpl

    # Criteria

    rollup = None
    criteria = [("partner_name", "=", "Partner A")]
    result = wh_execute(wh, locals())
    info(result.df)
    assert result.df.loc[1].sum()["revenue"] == partner_a_rev
    assert result.df.loc[1].mean()["rpl_lead_weighted"] == partner_a_rpl

    # Row Filters

    row_filters = [("revenue", ">", 20)]
    criteria = None
    result = wh_execute(wh, locals())
    info(result.df)
    assert result.df.loc[1].sum()["revenue"] == partner_a_rev
    assert result.df.loc[1].mean()["rpl_lead_weighted"] == partner_a_rpl


def test_report_formula_dimension(wh):
    metrics = ["revenue", "leads"]
    dimensions = ["partner_name_formula", "partner_name_formula_nested"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_where_criteria_conversions(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.campaigns"]["columns"][
        "created_at"
    ]["disabled_type_conversions"] = []
    wh = Warehouse(config=config)
    metrics = ["leads"]
    dimensions = ["campaign_created_at"]
    for field, op, val in CRITERIA_CONVERSION_TESTS:
        print("criteria:", field, op, val)
        criteria = [("campaign_name", "=", "Campaign 2B"), (field, op, val)]
        result = wh_execute(wh, locals())
        assert result.df.index.any()
        assert len(result.df) == 1
        assert result.df["leads"][0] == 1


def test_report_sqlite_date_conversions(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.campaigns"]["columns"][
        "created_at"
    ]["disabled_type_conversions"] = []
    wh = Warehouse(config=config)
    params = get_date_conversion_test_params()
    result = wh.execute(**params)
    assert result
    df = result.df.reset_index()
    row = df.iloc[0]
    info(df)
    for field, value in EXPECTED_DATE_CONVERSION_VALUES:
        print(f"Checking {field} = {value}")
        assert row[field] == value


def test_report_datasource_priority(wh):
    metrics = ["revenue", "leads", "sales"]
    dimensions = ["partner_name"]
    report = Report(wh, metrics=metrics, dimensions=dimensions)
    assert report.queries[0].get_datasource_name() == "testdb1"


def test_report_table_priority(config):
    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]
    report = Report(wh, metrics=metrics, dimensions=dimensions)
    assert report.queries[0].get_datasource_name() == "testdb1"
    assert report.queries[0].table_set.ds_table.name == "leads"

    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    wh = Warehouse(config=config)
    report = Report(wh, metrics=metrics, dimensions=dimensions)
    assert report.queries[0].get_datasource_name() == "testdb1"
    assert report.queries[0].table_set.ds_table.name == "sales"


def test_report_table_criteria_limits(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", ">=", "2020-04-30"]
    ]
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", ">=", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", "<", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"


def test_report_table_criteria_limits_with_type_conversions(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", ">=", "2020-04-30"]
    ]
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("hour", ">=", "2020-04-30 23:00:00")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("hour", ">=", "2020-04-29 23:00:00")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"


def test_report_table_criteria_limits_ignore_incompatible_temporal_criteria(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", ">=", "2020-04-30"]
    ]
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", ">=", "2020-04-30"), ("day_of_week", "=", 4)],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"


def test_report_table_criteria_limits_with_year_criteria(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", ">=", "2020-04-30"]
    ]
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("year", "=", 2020)],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("year", ">=", 2021)],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"


def test_report_table_criteria_limits_with_month_criteria(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", ">=", "2020-04-30"]
    ]
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("month", "=", "2020-04")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("month", "=", "2020-05")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"


def test_report_table_criteria_limits_on_joined_dimension(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["partner_name", "=", "Partner B"]
    ]

    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("partner_name", "=", "Partner B")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("partner_name", "=", "Partner A")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"


def test_report_table_criteria_limits_multiple_limits(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["partner_name", "=", "Partner B"],
        ["date", ">=", "2020-04-30"],
    ]
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    wh = Warehouse(config=config)
    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("partner_name", "=", "Partner B"), ("date", ">=", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("partner_name", "=", "Partner B")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"

    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", ">=", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"


def test_report_table_criteria_limits_operator_variants(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["partner_name", "in", ["Partner A", "Partner B"]]
    ]
    wh = Warehouse(config=config)
    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("partner_name", "=", "Partner B")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"
    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("partner_name", "=", "Partner C")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"

    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", "between", ["2020-04-30", "2020-04-30"]]
    ]
    wh = Warehouse(config=config)
    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", "=", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"
    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", "<", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"


def test_report_table_criteria_limits_relative_dates(config, monkeypatch):
    import datetime as py_datetime
    import zillion.datasource as datasource_module

    class FrozenDateTime(py_datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            result = cls(2020, 7, 29, 12, 0, 0)
            if tz is not None:
                return tz.fromutc(result.replace(tzinfo=tz))
            return result

    monkeypatch.setattr(datasource_module.datetime, "datetime", FrozenDateTime)

    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None

    metrics = ["repeated_metric"]
    dimensions = ["partner_name"]

    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", ">=", "90 days ago"]
    ]
    wh = Warehouse(config=config)
    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", ">=", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"
    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", ">=", "2020-04-29")],
    )
    assert report.queries[0].table_set.ds_table.name == "leads"

    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["priority"] = 0
    config["datasources"]["testdb1"]["tables"]["main.sales"]["columns"]["created_at"][
        "type_conversion_prefix"
    ] = None
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["date", ">=", "last 90 days"]
    ]
    wh = Warehouse(config=config)
    report = Report(
        wh,
        metrics=metrics,
        dimensions=dimensions,
        criteria=[("date", ">=", "2020-04-30")],
    )
    assert report.queries[0].table_set.ds_table.name == "sales"


def test_report_table_criteria_limits_invalid_operator(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["partner_name", "like", "Partner %"]
    ]
    from marshmallow.exceptions import ValidationError

    with pytest.raises(ValidationError):
        Warehouse(config=config)


def test_report_table_criteria_limits_unknown_dimension(config):
    config = config.copy()
    config["datasources"]["testdb1"]["tables"]["main.sales"]["criteria_limits"] = [
        ["unknown_dimension", "=", "x"]
    ]

    with pytest.raises(WarehouseException):
        Warehouse(config=config)


def test_report_disabled_tables(wh):
    metrics = ["revenue", "leads", "sales"]
    dimensions = ["partner_name"]
    disabled_tables = ["main.sales"]
    report = Report(
        wh, metrics=metrics, dimensions=dimensions, disabled_tables=disabled_tables
    )
    all_tables = set()
    for query in report.queries:
        tables = [x.fullname for x in query.get_tables()]
        all_tables.update(tables)

    # Should use the aggregated stats table instead
    assert "main.sales" not in all_tables

    disabled_tables = ["main.sales", "main.aggregated_stats"]
    with pytest.raises(UnsupportedGrainException):
        Report(
            wh, metrics=metrics, dimensions=dimensions, disabled_tables=disabled_tables
        )

    # Test dim-only case
    metrics = None
    dimensions = ["partner_name"]
    disabled_tables = ["main.partners"]
    with pytest.raises(UnsupportedGrainException):
        Report(
            wh, metrics=metrics, dimensions=dimensions, disabled_tables=disabled_tables
        )


def test_report_multi_datasource(wh):
    metrics = ["revenue", "leads", "sales", "revenue_mean"]
    dimensions = ["partner_name"]
    report = Report(wh, metrics=metrics, dimensions=dimensions)
    assert len(report.queries) == 2
    result = report.execute()
    assert result
    info(result.df)


def test_report_save_and_load(saved_wh):
    metrics = ["revenue", "leads", "sales"]
    dimensions = ["partner_name"]
    rollup = RollupTypes.ALL
    report = Report(saved_wh, metrics=metrics, dimensions=dimensions, rollup=rollup)
    spec_id = report.save()

    # Sneaking a test of these in here too
    wh = Warehouse.load_warehouse_for_report(spec_id)
    report = Warehouse.load_report_and_warehouse(spec_id)

    try:
        result = saved_wh.execute_id(spec_id)
        assert result
        info(result.df)
    finally:
        saved_wh.delete_report(spec_id)


def test_report_save_with_meta(saved_wh):
    metrics = ["revenue"]
    dimensions = ["partner_name"]
    report = Report(saved_wh, metrics=metrics, dimensions=dimensions)
    spec_id = report.save(meta=dict(title="My test report"))
    try:
        report = saved_wh.load_report(spec_id)
        assert report.meta and report.meta.get("title", None) == "My test report"
    finally:
        saved_wh.delete_report(spec_id)


def test_report_adhoc_metric_save_and_load(saved_wh):
    metrics = ["revenue", {"formula": "{revenue} > 3*{lead_id}", "name": "testmetric"}]
    dimensions = ["partner_name", "lead_id"]
    report = Report(saved_wh, metrics=metrics, dimensions=dimensions)
    spec_id = report.save()
    try:
        result = saved_wh.execute_id(spec_id)
        assert result
        info(result.df)
    finally:
        saved_wh.delete_report(spec_id)


def test_report_load_invalid_id(saved_wh):
    with pytest.raises(InvalidReportIdException):
        result = saved_wh.execute_id(-1)


def test_report_sub_report_by_id(saved_wh):
    metrics = ["leads"]
    dimensions = ["partner_name"]
    row_filters = [("leads", ">", 2)]  # Should only leave Partner A
    report = Report(
        saved_wh, metrics=metrics, dimensions=dimensions, row_filters=row_filters
    )
    spec_id = report.save()
    spec_id2 = None

    try:
        criteria = [("partner_name", "in report", spec_id)]
        report = Report(
            saved_wh,
            metrics=["sales"],
            dimensions=dimensions,
            criteria=criteria,
        )
        # Save and load a report with a sub-report
        spec_id2 = report.save()
        report = saved_wh.load_report(spec_id2)
        result = report.execute()
        assert result.df.index.unique("partner_name").tolist() == ["Partner A"]
        info(result.df)

        criteria = [("partner_name", "not in report", spec_id)]
        report = Report(
            saved_wh,
            metrics=["sales"],
            dimensions=dimensions,
            criteria=criteria,
        )
        result = report.execute()
        assert set(result.df.index.unique("partner_name").tolist()) == set(
            [
                "Partner B",
                "Partner C",
            ]
        )
        info(result.df)

        # Invalid sub report spec ID
        with pytest.raises(InvalidReportIdException):
            criteria = [("partner_name", "not in report", -1)]
            report = Report(
                saved_wh,
                metrics=["sales"],
                dimensions=dimensions,
                criteria=criteria,
            )

    finally:
        saved_wh.delete_report(spec_id)
        if spec_id2:
            saved_wh.delete_report(spec_id2)


def test_report_sub_report_with_params(saved_wh):
    report = Report(
        saved_wh,
        metrics=["sales"],
        dimensions=["partner_name"],
        criteria=[
            (
                "partner_name",
                "in report",
                dict(
                    metrics=["leads"],
                    dimensions=["partner_name"],
                    row_filters=[("leads", ">", 2)],  # Should only leave Partner A
                ),
            )
        ],
    )
    result = report.execute()
    assert result.df.index.unique("partner_name").tolist() == ["Partner A"]
    info(result.df)

    # Invalid sub report field
    with pytest.raises(InvalidFieldException):
        Report(
            saved_wh,
            metrics=["sales"],
            dimensions=["partner_name"],
            criteria=[
                (
                    "partner_name",
                    "in report",
                    dict(metrics=["blabla"], dimensions=["partner_name"]),
                )
            ],
        )

    # Invalid sub report fields
    with pytest.raises(TypeError):
        Report(
            saved_wh,
            metrics=["sales"],
            dimensions=["partner_name"],
            criteria=[
                (
                    "partner_name",
                    "in report",
                    dict(
                        foo=["blabla"],
                    ),
                )
            ],
        )


def test_report_adhoc_datasource(wh, adhoc_ds):
    metrics = ["revenue", "adhoc_metric"]
    dimensions = ["partner_name"]
    result = wh.execute(metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds])
    assert result
    info(result.df)


def test_report_save_and_load_adhoc_datasource(saved_wh, adhoc_ds):
    metrics = ["revenue", "leads", "adhoc_metric"]
    dimensions = ["partner_name"]
    report = saved_wh.save_report(
        metrics=metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
    )
    spec_id = report.save()
    try:
        result = saved_wh.execute_id(spec_id, adhoc_datasources=[adhoc_ds])
        assert result
        info(result.df)
    finally:
        saved_wh.delete_report(spec_id)


def test_report_missing_adhoc_datasource_save_and_load(saved_wh, adhoc_ds):
    metrics = ["revenue", "leads", "adhoc_metric"]
    dimensions = ["partner_name"]
    report = saved_wh.save_report(
        metrics=metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
    )
    spec_id = report.save()
    try:
        with pytest.raises(ReportException):
            result = saved_wh.execute_id(spec_id)
    finally:
        saved_wh.delete_report(spec_id)


def test_report_invalid_adhoc_datasource(wh, adhoc_ds):
    metrics = ["revenue", "adhoc_metric"]
    dimensions = ["partner_name"]
    metric = Metric("campaign_name", "String(32)")  # This is a dimension in other DSes
    adhoc_ds.add_metric(metric)
    with pytest.raises(WarehouseException):
        result = wh.execute(
            metrics, dimensions=dimensions, adhoc_datasources=[adhoc_ds]
        )


def test_regular_datasource_adhoc(config):
    ds1 = DataSource("testdb1", config=config["datasources"]["testdb1"])
    ds2 = DataSource("testdb2", config=config["datasources"]["testdb2"])
    wh = Warehouse(datasources=[ds1])
    metrics = ["leads", "sales", "aggr_sales"]
    dimensions = ["partner_name", "campaign_name"]
    result = wh.execute(metrics, dimensions=dimensions, adhoc_datasources=[ds2])
    assert result
    info(result.df)


def test_only_adhoc_datasource(adhoc_ds):
    wh = Warehouse(datasources=[adhoc_ds])
    metrics = ["adhoc_metric"]
    dimensions = ["partner_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_no_use_full_column_names(config):
    ds = DataSource("testdb2", config=config["datasources"]["testdb2"])
    wh = Warehouse(datasources=[ds])
    metrics = ["leads", "sales", "aggr_sales"]
    dimensions = ["partner_name", "campaign_name"]
    result = wh_execute(wh, locals())
    assert result
    info(result.df)


def test_report_column_required_grain(config):
    ds = DataSource("testdb2", config=config["datasources"]["testdb2"])
    wh = Warehouse(datasources=[ds])
    metrics = ["revenue", "sales"]
    dimensions = ["campaign_name"]
    with pytest.raises(UnsupportedGrainException):
        result = wh_execute(wh, locals())


def test_ds_metric_formula_sql_injection(config):
    # example = r"""I don't like "special" ch;ars ¯\_(ツ)_/¯"""
    table_config = config["datasources"]["testdb1"]["tables"]["main.sales"]
    column_config = table_config["columns"]["revenue"]
    column_config["fields"].append(
        {
            "name": "ds_injection",
            "ds_formula": "IFNULL(sales.revenue, 0);select * from sales",
        }
    )
    metrics = ["revenue", "ds_injection"]
    dimensions = ["partner_name"]
    wh = Warehouse(config=config)
    with pytest.raises(DisallowedSQLException):
        result = wh_execute(wh, locals())


def test_ds_dim_formula_sql_injection(config):
    # example = r"""I don't like "special" ch;ars ¯\_(ツ)_/¯"""
    table_config = config["datasources"]["testdb1"]["tables"]["main.sales"]
    column_config = table_config["columns"]["lead_id"]
    column_config["fields"].append(
        {
            "name": "ds_injection",
            "ds_formula": "IF(sales.lead_id > 0, 1, 0);select * from sales",
        }
    )
    metrics = ["revenue"]
    dimensions = ["partner_name", "ds_injection"]
    wh = Warehouse(config=config)
    with pytest.raises(DisallowedSQLException):
        result = wh_execute(wh, locals())


def test_metric_formula_sql_injection(config):
    config["metrics"].append(
        dict(
            name="rpl_injection",
            aggregation=AggregationTypes.MEAN,
            rounding=2,
            formula="{revenue}/{leads};select * from leads",
        )
    )

    metrics = ["revenue", "rpl_injection"]
    dimensions = ["partner_name"]
    wh = Warehouse(config=config)
    with pytest.raises(DisallowedSQLException):
        result = wh_execute(wh, locals())


def test_weighting_metric_sql_injection(config):
    config["metrics"].append(
        dict(
            name="rpl_injection",
            aggregation=AggregationTypes.MEAN,
            rounding=2,
            formula="{revenue}/{leads}",
            weighting_metric="main_sales_quantity;select * from leads",
        )
    )

    metrics = ["revenue", "rpl_injection"]
    dimensions = ["partner_name"]
    wh = Warehouse(config=config)
    with pytest.raises(InvalidFieldException):
        result = wh_execute(wh, locals())


def test_adhoc_metric_sql_injection(wh):
    metrics = [
        "revenue",
        {"formula": "{revenue};select * from leads", "name": "rev_injection"},
    ]
    dimensions = ["partner_name"]
    with pytest.raises(DisallowedSQLException):
        result = wh_execute(wh, locals())


def test_criteria_sql_injection(wh):
    metrics = ["leads", "sales"]
    dimensions = ["campaign_name"]

    criteria = [("campaign_name", "!=", "Campaign 2B';select * from leads --")]
    result = wh_execute(wh, locals())

    criteria = [("select * from leads", "!=", "Campaign 2B")]
    with pytest.raises(InvalidFieldException):
        result = wh_execute(wh, locals())

    criteria = [("campaign_name", "select * from leads", "Campaign 2B")]
    with pytest.raises(ZillionException):
        result = wh_execute(wh, locals())

    criteria = [("campaign_date", "=", "select * from leads --")]
    result = wh_execute(wh, locals())

    criteria = [("campaign_date", "=", "';select * from leads --")]
    result = wh_execute(wh, locals())

    criteria = [("campaign_date", "=", "'select * from leads;'")]
    result = wh_execute(wh, locals())

    criteria = [("campaign_date", "=", '";select * from leads --')]
    result = wh_execute(wh, locals())


def test_row_filter_sql_injection(wh):
    metrics = ["leads", "revenue"]
    dimensions = ["partner_name"]
    row_filters = [("revenue", ">", "11;select * from leads")]
    with pytest.raises(ZillionException):
        result = wh_execute(wh, locals())


def test_pivot_sql_injection(wh):
    metrics = ["leads", "revenue"]
    dimensions = ["partner_name", "campaign_name"]
    pivot = ["partner_name;select * from leads"]
    with pytest.raises(ZillionException):
        result = wh_execute(wh, locals())


def test_metric_name_sql_injection(config):
    config["metrics"].append(
        dict(
            name="select * from leads",
            aggregation=AggregationTypes.MEAN,
            rounding=2,
            formula="{revenue}/{leads}",
        )
    )
    from marshmallow.exceptions import ValidationError

    with pytest.raises(ValidationError):
        wh = Warehouse(config=config)


def test_dimension_name_sql_injection(config):
    config["dimensions"].append(dict(name="select * from leads", type="String(64)"))
    from marshmallow.exceptions import ValidationError

    with pytest.raises(ValidationError):
        wh = Warehouse(config=config)


def test_type_conversion_prefix_sql_injection(config):
    table_config = config["datasources"]["testdb1"]["tables"]["main.sales"]
    table_config["columns"]["created_at"]["type_conversion_prefix"] = (
        "select * from sales;--"
    )
    metrics = ["sales"]
    dimensions = ["partner_name"]
    from marshmallow.exceptions import ValidationError

    with pytest.raises(ValidationError):
        wh = Warehouse(config=config)


def test_query_prefix_analysis_skips_non_mysql():
    query, prefixed_select, unprefixed_select, cost_calls, kill_checks = (
        _make_prefix_analysis_query(100, 10, dialect_name="postgresql")
    )

    with update_zillion_config(dict(DATASOURCE_QUERY_ANALYZE_PREFIX=True)):
        query._analyze_query_prefix()

    assert cost_calls == []
    assert kill_checks == []
    assert query.select is prefixed_select
    assert query._select_without_prefix is unprefixed_select
    assert query._query_prefix == "STRAIGHT_JOIN"


def test_query_prefix_analysis_drops_expensive_prefix():
    query, prefixed_select, unprefixed_select, cost_calls, kill_checks = (
        _make_prefix_analysis_query(1000, 100)
    )

    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_ANALYZE_PREFIX=True,
            DATASOURCE_QUERY_PREFIX_COST_RATIO=5,
            DATASOURCE_QUERY_PREFIX_MIN_COST_DIFFERENCE=100,
        )
    ):
        query._analyze_query_prefix()

    assert cost_calls == [prefixed_select, unprefixed_select]
    assert kill_checks == [True, True]
    assert query.select is unprefixed_select
    assert query._select_without_prefix is None
    assert query._query_prefix is None


def test_query_prefix_analysis_keeps_prefix_when_cost_delta_is_too_small():
    query, prefixed_select, unprefixed_select, cost_calls, kill_checks = (
        _make_prefix_analysis_query(100, 30)
    )

    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_ANALYZE_PREFIX=True,
            DATASOURCE_QUERY_PREFIX_COST_RATIO=5,
            DATASOURCE_QUERY_PREFIX_MIN_COST_DIFFERENCE=10,
        )
    ):
        query._analyze_query_prefix()

    assert cost_calls == [prefixed_select, unprefixed_select]
    assert kill_checks == [True, True]
    assert query.select is prefixed_select
    assert query._select_without_prefix is unprefixed_select
    assert query._query_prefix == "STRAIGHT_JOIN"


def test_query_prefix_analysis_keeps_prefix_when_config_is_invalid(monkeypatch):
    query, prefixed_select, unprefixed_select, cost_calls, kill_checks = (
        _make_prefix_analysis_query(1000, 100)
    )
    warnings = []
    monkeypatch.setattr(
        report_module, "warn", lambda msg, **kwargs: warnings.append(msg)
    )

    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_ANALYZE_PREFIX=True,
            DATASOURCE_QUERY_PREFIX_COST_RATIO=1,
        )
    ):
        query._analyze_query_prefix()

    assert cost_calls == []
    assert kill_checks == []
    assert query.select is prefixed_select
    assert query._select_without_prefix is unprefixed_select
    assert query._query_prefix == "STRAIGHT_JOIN"
    assert warnings
    assert "Could not analyze query prefix" in warnings[0]


@pytest.mark.parametrize("condition_key", ["index_condition", "attached_condition"])
@pytest.mark.parametrize(
    "condition, expected",
    [
        ("  (`sample`.`facts`.`created_at` >= '2026-01-01 13:30:00')", True),
        ("created_at > '2026-01-01'", True),
        (
            "created_at >= '2026-01-01' and created_at "
            "< <cache>(('2026-02-01' + interval 1 day))",
            True,
        ),
        ("created_at < '2026-02-01'", False),
        ("created_at >= 100 and created_at < 200", False),
        ("created_at >= 'not-a-date'", False),
        ("created_at >= '2026-01-01' or created_at < '2026-02-01'", False),
        ("not (created_at >= '2026-01-01')", False),
        ("updated_at >= '2026-01-01'", False),
    ],
)
def test_query_prefix_date_range_scan(condition_key, condition, expected):
    table = {
        "access_type": "range",
        "used_key_parts": ["created_at"],
        condition_key: condition,
    }

    assert report_module.DataSourceQuery._has_date_range_scan(table) is expected


@pytest.mark.parametrize("ratio", [1.5, 5])
@pytest.mark.parametrize(
    "driver_access, filtered, fanout_access, fact_access",
    [
        ("index", "90.32", "ref", "eq_ref"),
        ("ALL", "1.00", "ref", "ref"),
        ("range", "20.00", "ref", "eq_ref"),
        ("const", "100.00", "ref", "eq_ref"),
        ("eq_ref", None, "ref_or_null", "ref_or_null"),
        ("const", "100.00", "ref", "ref"),
    ],
)
def test_query_prefix_analysis_guards_date_first_plan(
    prefix_analysis_plans,
    ratio,
    driver_access,
    filtered,
    fanout_access,
    fact_access,
    monkeypatch,
):
    prefixed_plan, unprefixed_plan = prefix_analysis_plans
    joins = unprefixed_plan["query_block"]["grouping_operation"]["nested_loop"]
    joins[0]["table"]["access_type"] = driver_access
    if filtered is None:
        joins[0]["table"].pop("filtered")
    else:
        joins[0]["table"]["filtered"] = filtered
    joins[1]["table"]["access_type"] = fanout_access
    joins[2]["table"]["access_type"] = fact_access
    query, prefixed_select, unprefixed_select, cost_calls, kill_checks = (
        _make_prefix_analysis_query(
            1000000, 1000, prefixed_plan=prefixed_plan, unprefixed_plan=unprefixed_plan
        )
    )
    messages = []
    monkeypatch.setattr(report_module, "info", messages.append)

    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_ANALYZE_PREFIX=True,
            DATASOURCE_QUERY_PREFIX_COST_RATIO=ratio,
            DATASOURCE_QUERY_PREFIX_MIN_COST_DIFFERENCE=100,
        )
    ):
        query._analyze_query_prefix()

    assert query.select is prefixed_select
    assert query._select_without_prefix is unprefixed_select
    assert query._query_prefix == "STRAIGHT_JOIN"
    assert cost_calls == [prefixed_select, unprefixed_select]
    assert kill_checks == [True, True]
    assert any("Keeping query prefix STRAIGHT_JOIN" in message for message in messages)


@pytest.mark.parametrize(
    "scenario",
    [
        "full_scan",
        "numeric_range",
        "unique_join",
        "fact_range",
        "fact_index",
        "fact_full_scan",
        "fact_const",
        "date_first",
        "date_second",
        "missing_table",
        "duplicate_table",
        "other_prefix",
    ],
)
def test_query_prefix_analysis_drops_prefix_outside_guard(
    prefix_analysis_plans, scenario
):
    prefixed_plan, unprefixed_plan = prefix_analysis_plans
    driver = prefixed_plan["query_block"]["grouping_operation"]["nested_loop"][0][
        "table"
    ]
    joins = unprefixed_plan["query_block"]["grouping_operation"]["nested_loop"]
    if scenario == "full_scan":
        driver["access_type"] = "ALL"
    elif scenario == "numeric_range":
        driver["attached_condition"] = "created_at >= 100"
    elif scenario == "unique_join":
        joins[1]["table"]["access_type"] = "eq_ref"
    elif scenario == "fact_range":
        joins[2]["table"] = dict(driver)
    elif scenario == "fact_index":
        joins[2]["table"]["access_type"] = "index"
    elif scenario == "fact_full_scan":
        joins[2]["table"]["access_type"] = "ALL"
    elif scenario == "fact_const":
        joins[2]["table"]["access_type"] = "const"
    elif scenario == "date_first":
        joins.insert(0, joins.pop())
    elif scenario == "date_second":
        joins.insert(1, joins.pop())
    elif scenario == "missing_table":
        joins.pop()
    elif scenario == "duplicate_table":
        joins.append({"table": {"table_name": "facts", "access_type": "eq_ref"}})
    query, prefixed_select, unprefixed_select, cost_calls, kill_checks = (
        _make_prefix_analysis_query(
            1000000, 1000, prefixed_plan=prefixed_plan, unprefixed_plan=unprefixed_plan
        )
    )
    if scenario == "other_prefix":
        query._query_prefix = "OTHER_HINT"

    with update_zillion_config(
        dict(
            DATASOURCE_QUERY_ANALYZE_PREFIX=True,
            DATASOURCE_QUERY_PREFIX_COST_RATIO=5,
            DATASOURCE_QUERY_PREFIX_MIN_COST_DIFFERENCE=100,
        )
    ):
        query._analyze_query_prefix()

    assert query.select is unprefixed_select
    assert query._select_without_prefix is None
    assert query._query_prefix is None
    assert cost_calls == [prefixed_select, unprefixed_select]
    assert kill_checks == [True, True]


@pytest.mark.parametrize(
    "wrapper", ["grouping_operation", "ordering_operation", "duplicates_removal"]
)
def test_query_prefix_plan_join_tables_unwraps_operations(wrapper):
    tables = [{"table_name": "accounts"}, {"table_name": "facts"}]
    plan = {
        "query_block": {
            wrapper: {"nested_loop": [{"table": table} for table in tables]}
        }
    }

    assert report_module.DataSourceQuery._get_plan_join_tables(plan) == tables


def test_query_prefix_cost_retains_plan_and_closes_result(
    prefix_analysis_plans, monkeypatch
):
    prefixed_plan, _ = prefix_analysis_plans
    query, prefixed_select, *_ = _make_prefix_analysis_query(1000000, 1000)
    del query._get_query_cost
    executed = []
    closed = []
    result = SimpleNamespace(
        scalar=lambda: report_module.json.dumps(prefixed_plan),
        close=lambda: closed.append(True),
    )

    def execute(statement):
        executed.append(statement)
        return result

    query._conn = SimpleNamespace(execute=execute)
    monkeypatch.setattr(report_module, "ExplainJSON", lambda select: select)

    assert query._get_query_cost(prefixed_select) == 1000000
    assert query._query_cost_plan == prefixed_plan
    assert executed == [prefixed_select]
    assert closed == [True]


def test_table_name_sql_injection(config):
    tables = config["datasources"]["testdb1"]["tables"]
    del tables["main.sales"]
    # Since this table doesn't actually match a table name it shouldn't ever
    # become a part of the warehouse.
    tables["select * from leads;--"] = {
        "type": TableTypes.METRIC,
        "create_fields": True,
        "columns": {
            "id": {
                "fields": [{"name": "sales", "ds_formula": "COUNT(DISTINCT sales.id)"}]
            },
            "lead_id": {"fields": ["lead_id"]},
        },
    }

    with pytest.raises(DisallowedSQLException):
        Warehouse(config=config)


def test_report_criteria_not_equal_list_excludes_all_values(wh):
    result = wh.execute(
        metrics=["revenue"],
        dimensions=["partner_name"],
        criteria=[("partner_name", "!=", ["Partner A", "Partner B"])],
    )
    assert result.df.index.tolist() == ["Partner C"]


def test_report_date_conversion_not_equal_and_not_between_fractional_seconds(tmp_path):
    db_path = tmp_path / "frac_dates.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE events (id INTEGER PRIMARY KEY, created_at DATETIME, val INTEGER)"
        )
        conn.execute(
            "INSERT INTO events VALUES (1, '2020-04-30 23:59:59.500', 10)"
        )
        conn.execute(
            "INSERT INTO events VALUES (2, '2020-05-01 00:00:00.000', 25)"
        )

    wh = Warehouse(
        config={
            "datasources": {
                "ev": {
                    "connect": f"sqlite:///{db_path}",
                    "tables": {
                        "main.events": {
                            "type": TableTypes.METRIC,
                            "create_fields": True,
                            "primary_key": ["id"],
                            "columns": {
                                "id": {"fields": ["id"]},
                                "created_at": {
                                    "fields": ["created_at"],
                                    "allow_type_conversions": True,
                                },
                                "val": {"fields": ["val"]},
                            },
                        }
                    },
                }
            }
        }
    )

    res_neq = wh.execute(
        metrics=["val"],
        dimensions=["date"],
        criteria=[("date", "!=", "2020-04-30")],
    )
    assert res_neq.df.index.tolist() == ["2020-05-01"]
    assert res_neq.df.loc["2020-05-01", "val"] == 25

    res_nb = wh.execute(
        metrics=["val"],
        dimensions=["date"],
        criteria=[("date", "not between", ["2020-04-29", "2020-04-30"])],
    )
    assert res_nb.df.index.tolist() == ["2020-05-01"]
    assert res_nb.df.loc["2020-05-01", "val"] == 25

    # Temporal criteria_limits must also respect fractional seconds
    ds = wh.get_datasource("ev")
    tbl = ds.get_table("main.events")
    dt_field = wh.get_dimension("datetime")
    assert (
        ds._criteria_limit_met(
            [tbl],
            ["date", "!=", "2020-04-30"],
            [(dt_field, ">=", "2020-04-30 23:59:59.500")],
        )
        is False
    )
    assert (
        ds._criteria_limit_met(
            [tbl],
            ["date", "!=", "2020-04-30"],
            [(dt_field, ">=", "2020-05-01 00:00:00")],
        )
        is True
    )


def test_report_criteria_limits_multi_table_preserves_limit_kind(tmp_path):
    db_path = tmp_path / "multi_kind.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE t_fact (id INTEGER PRIMARY KEY, d_id INTEGER, created_at DATETIME, m INTEGER)"
        )
        conn.execute(
            "CREATE TABLE t_dim (d_id INTEGER PRIMARY KEY, plain_date TEXT)"
        )

    wh = Warehouse(
        config={
            "datasources": {
                "mk": {
                    "connect": f"sqlite:///{db_path}",
                    "tables": {
                        "main.t_fact": {
                            "type": TableTypes.METRIC,
                            "create_fields": True,
                            "primary_key": ["id"],
                            "columns": {
                                "id": {"fields": ["id"]},
                                "d_id": {"fields": ["d_id"]},
                                "created_at": {
                                    "fields": ["created_at"],
                                    "allow_type_conversions": True,
                                },
                                "m": {"fields": ["m"]},
                            },
                        },
                        "main.t_dim": {
                            "type": TableTypes.DIMENSION,
                            "create_fields": True,
                            "primary_key": ["d_id"],
                            "columns": {
                                "d_id": {"fields": ["d_id"]},
                                "plain_date": {
                                    "fields": ["date"],
                                    "allow_type_conversions": False,
                                },
                            },
                        },
                    },
                }
            }
        }
    )
    ds = wh.get_datasource("mk")
    t_fact = ds.get_table("main.t_fact")
    t_dim = ds.get_table("main.t_dim")
    hour_field = wh.get_dimension("hour")

    # Even when t_dim (non-conversion date column) comes after t_fact (conversion
    # date column), t_fact's limit_kind='date' must be preserved!
    assert (
        ds._criteria_limit_met(
            [t_fact, t_dim],
            ["date", ">=", "2020-04-30"],
            [(hour_field, ">=", "2020-04-30 12:00:00")],
        )
        is True
    )


def test_report_wavg_null_masking_and_zero_weight_and_vectorized_rollup(wh):
    import numpy as np

    cr = report_module.DirectCombinedResult(wh, [], [])

    # NULL metric row's weight must NOT inflate denominator
    d = pd.Series([10.0, np.nan], name="rate")
    w = pd.Series([100.0, 100.0], name="weight")
    assert cr._wavg(d, w) == 10.0

    # Zero total weight must trigger warning + simple mean fallback (never silent NaN)
    d_zero = pd.Series([10.0, 20.0], name="rate")
    w_zero = pd.Series([0.0, 0.0], name="weight")
    assert cr._wavg(d_zero, w_zero) == 15.0
    assert any("ZeroDivisionError" in msg for msg in cr.warnings)

    with pytest.raises(ZeroDivisionError):
        cr._wavg(d_zero, w_zero, raise_on_zero_div_error=True)

    # Vectorized multi-level rollup matches _wavg on NULLs and zero-weight groups
    idx = pd.MultiIndex.from_tuples(
        [("g1", "a"), ("g1", "b"), ("g2", "a"), ("g2", "b")],
        names=["grp", "sub"],
    )
    df = pd.DataFrame(
        {"rate": [10.0, np.nan, 4.0, 8.0], "weight": [100.0, 100.0, 0.0, 0.0]},
        index=idx,
    )
    dims = OrderedDict([("grp", None), ("sub", None)])
    rolled = cr._get_multi_rollup_df(
        df.copy(),
        rollup=1,
        dimensions=dims,
        aggrs={"rate": "mean", "weight": "sum"},
        wavgs=[("rate", "weight")],
    )
    assert rolled.loc[("g1", ROLLUP_INDEX_LABEL), "rate"] == 10.0
    assert rolled.loc[("g2", ROLLUP_INDEX_LABEL), "rate"] == 6.0


@pytest.mark.parametrize(
    "condition, expected",
    [
        ("(`sample`.`facts`.`created_at` between '2026-01-01' and '2026-01-31')", True),
        ("created_at not between '2026-01-01' and '2026-01-31'", False),
        ("created_at >= '2026-01-01' and (status = 'a' or status = 'b')", True),
        ("created_at >= '2026-01-01' and not (status = 'deleted')", True),
        ("(created_at >= '2026-01-01' or status = 'vip')", False),
        ("not (created_at >= '2026-01-01' and status = 'a')", False),
    ],
)
def test_query_prefix_date_range_scan_between_and_unrelated_or_not(condition, expected):
    table = {
        "access_type": "range",
        "used_key_parts": ["created_at"],
        "attached_condition": condition,
    }
    assert report_module.DataSourceQuery._has_date_range_scan(table) is expected


def test_row_filter_quotes_and_injection_safety(tmp_path):
    db_path = tmp_path / "quotes.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, acct_name TEXT, amt INTEGER)"
        )
        conn.execute("INSERT INTO accounts VALUES (1, \"O'Reilly\", 50)")
        conn.execute("INSERT INTO accounts VALUES (2, 'Acme', 20)")

    wh = Warehouse(
        config={
            "datasources": {
                "q": {
                    "connect": f"sqlite:///{db_path}",
                    "tables": {
                        "main.accounts": {
                            "type": TableTypes.METRIC,
                            "create_fields": True,
                            "primary_key": ["id"],
                            "columns": {
                                "id": {"fields": ["id"]},
                                "acct_name": {"fields": ["acct_name"]},
                                "amt": {"fields": ["amt"]},
                            },
                        }
                    },
                }
            }
        }
    )

    res = wh.execute(
        metrics=["amt"],
        dimensions=["acct_name"],
        row_filters=[("acct_name", "=", "O'Reilly")],
    )
    assert res.df.index.tolist() == ["O'Reilly"]

    # Attempted pandas query injection must match 0 rows, not bypass the filter
    res_inj = wh.execute(
        metrics=["amt"],
        dimensions=["acct_name"],
        row_filters=[("acct_name", "=", "Acme' or 1 == 1 or 'a' == 'a")],
    )
    assert res_inj.df.empty


def test_combined_result_row_hash_normalization_and_collision_safety(wh):
    import decimal

    cr = report_module.DirectCombinedResult(wh, [], ["d1", "d2"])
    assert cr._get_row_hash([1, "x"]) == cr._get_row_hash([1.0, "x"])
    assert cr._get_row_hash([1, "x"]) == cr._get_row_hash([decimal.Decimal("1.00"), "x"])
    assert cr._get_row_hash([None, "x"]) != cr._get_row_hash(["None", "x"])
    assert cr._get_row_hash(["a|b", "c"]) != cr._get_row_hash(["a", "b|c"])


def test_report_df_display_does_not_mutate_df_index_names(wh):
    result = wh.execute(
        metrics=["revenue"],
        dimensions=["partner_name", "campaign_name"],
        rollup=None,
    )
    assert list(result.df.index.names) == ["partner_name", "campaign_name"]
    display = result.df_display
    assert list(display.index.names) == ["Partner Name", "Campaign Name"]
    assert list(result.df.index.names) == ["partner_name", "campaign_name"]


def test_report_subreport_depth_limit_and_no_dims(saved_wh):
    # Metrics-only subreport must raise ReportException, not TypeError
    with pytest.raises(ReportException, match="missing required dimension"):
        Report(
            saved_wh,
            metrics=["sales"],
            dimensions=["partner_name"],
            criteria=[("partner_name", "in report", {"metrics": ["leads"]})],
        )

    # Saved subreport chain deeper than MAX_REPORT_DEPTH must raise ZillionException
    spec_ids = []
    try:
        r1 = Report(saved_wh, metrics=["leads"], dimensions=["partner_name"])
        id1 = r1.save()
        spec_ids.append(id1)
        prev_id = id1
        for _ in range(report_module.MAX_REPORT_DEPTH - 1):
            r = Report(
                saved_wh,
                metrics=["leads"],
                dimensions=["partner_name"],
                criteria=[("partner_name", "in report", prev_id)],
            )
            prev_id = r.save()
            spec_ids.append(prev_id)

        with pytest.raises(ZillionException, match="Max sub-report depth exceeded"):
            Report(
                saved_wh,
                metrics=["sales"],
                dimensions=["partner_name"],
                criteria=[("partner_name", "in report", prev_id)],
            )
    finally:
        for sid in spec_ids:
            saved_wh.delete_report(sid)


def test_report_adhoc_weighting_metric_and_formula_expansion(wh, tmp_path):
    db_path = tmp_path / "adhoc_weight.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE adhoc_rates (partner_name TEXT PRIMARY KEY, adhoc_rate REAL, adhoc_weight INTEGER)"
        )
        conn.execute("INSERT INTO adhoc_rates VALUES ('Partner A', 10.0, 3)")
        conn.execute("INSERT INTO adhoc_rates VALUES ('Partner B', 20.0, 1)")

    adhoc_ds = DataSource(
        "adhoc_weight_ds",
        config={
            "connect": f"sqlite:///{db_path}",
            "metrics": [
                {
                    "name": "adhoc_rate",
                    "type": "Float",
                    "aggregation": "mean",
                    "weighting_metric": "adhoc_weight",
                    "rounding": 2,
                },
                {
                    "name": "adhoc_weight",
                    "type": "Integer",
                    "aggregation": "sum",
                },
                {
                    "name": "adhoc_rate_formula",
                    "formula": "{adhoc_rate} * 2",
                    "aggregation": "mean",
                    "weighting_metric": "adhoc_weight",
                    "rounding": 2,
                },
            ],
            "tables": {
                "main.adhoc_rates": {
                    "type": TableTypes.METRIC,
                    "create_fields": True,
                    "primary_key": ["partner_name"],
                    "columns": {
                        "partner_name": {"fields": ["partner_name"]},
                        "adhoc_rate": {"fields": ["adhoc_rate"]},
                        "adhoc_weight": {"fields": ["adhoc_weight"]},
                    },
                }
            },
        },
    )

    res = wh.execute(
        metrics=["adhoc_rate", "adhoc_rate_formula"],
        dimensions=["partner_name"],
        rollup=RollupTypes.TOTALS,
        adhoc_datasources=[adhoc_ds],
    )
    assert res.rollup_rows.iloc[0]["adhoc_rate"] == 12.5
    assert res.rollup_rows.iloc[0]["adhoc_rate_formula"] == 25.0


def test_report_direct_combined_result_matches_sqlite_fast_path(wh):
    report = Report(
        wh,
        metrics=["revenue", "main_sales_quantity"],
        dimensions=["partner_name", "campaign_name"],
        rollup=RollupTypes.ALL,
        order_by=[("revenue", OrderByTypes.DESC)],
    )
    query_results = report._execute_ds_queries(report.queries)
    assert len(query_results) == 1

    direct = report._create_combined_result(query_results, used_metrics=report.metrics)
    assert isinstance(direct, report_module.DirectCombinedResult)
    df_direct = direct.get_final_result(
        report.metrics,
        report.dimensions,
        report.row_filters,
        report.rollup,
        report.pivot,
        report.order_by,
        report.limit,
        report.limit_first,
    )

    sqlite_cr = report_module.SQLiteMemoryCombinedResult(
        wh, query_results, list(report.ds_dimensions.keys())
    )
    try:
        df_sqlite = sqlite_cr.get_final_result(
            report.metrics,
            report.dimensions,
            report.row_filters,
            report.rollup,
            report.pivot,
            report.order_by,
            report.limit,
            report.limit_first,
        )
    finally:
        sqlite_cr.clean_up()

    pd.testing.assert_frame_equal(df_direct, df_sqlite)


def test_report_multithread_order_none_workers_and_sibling_kill(wh):
    import threading

    report = Report(wh, metrics=["revenue"], dimensions=["partner_name"])
    killed_siblings = []
    started = threading.Event()
    release_sibling = threading.Event()

    class SlowSiblingQuery:
        def execute(self, timeout=None, label=None):
            started.set()
            release_sibling.wait(timeout=2)
            return "slow"

        def kill(self):
            killed_siblings.append(True)
            release_sibling.set()

    class FailingQuery:
        def execute(self, timeout=None, label=None):
            started.wait(timeout=2)
            raise RuntimeError("boom")

        def kill(self):
            pass

    class FastQuery:
        def __init__(self, value, delay):
            self.value = value
            self.delay = delay

        def execute(self, timeout=None, label=None):
            time.sleep(self.delay)
            return self.value

    # 1. None DATASOURCE_QUERY_WORKERS + deterministic ordering even when q2 finishes first
    with update_zillion_config(dict(DATASOURCE_QUERY_WORKERS=None)):
        ordered = report._execute_ds_queries_multithread(
            [FastQuery("first", 0.05), FastQuery("second", 0.0)]
        )
    assert ordered == ["first", "second"]

    # 2. Failure in one query kills running sibling
    with update_zillion_config(dict(DATASOURCE_QUERY_WORKERS=2)):
        with pytest.raises(RuntimeError, match="boom"):
            report._execute_ds_queries_multithread(
                [SlowSiblingQuery(), FailingQuery()]
            )
    assert killed_siblings == [True]

    # 3. Calling kill() on a DataSourceQuery before _conn is assigned marks KILLED cleanly
    dsq = report.queries[0]
    dsq._set_state(ExecutionState.QUERYING, assert_ready=True)
    try:
        assert dsq._conn is None
        dsq.kill()
        assert dsq._killed
    finally:
        dsq._set_state(ExecutionState.READY, set_if_killed=True)


def test_report_date_conversion_all_granularities_fractional_seconds(tmp_path):
    """Verify != and not between handle fractional seconds for year, month,
    date, hour, and minute conversions."""
    db_path = tmp_path / "frac_all_parts.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE ev (id INTEGER PRIMARY KEY, created_at DATETIME, val INTEGER)"
        )
        conn.execute("INSERT INTO ev VALUES (1, '2020-12-31 23:59:59.500', 10)")
        conn.execute("INSERT INTO ev VALUES (2, '2021-01-01 00:00:00.000', 20)")

    wh = Warehouse(
        config={
            "datasources": {
                "ev": {
                    "connect": f"sqlite:///{db_path}",
                    "tables": {
                        "main.ev": {
                            "type": TableTypes.METRIC,
                            "create_fields": True,
                            "primary_key": ["id"],
                            "columns": {
                                "id": {"fields": ["id"]},
                                "created_at": {
                                    "fields": ["created_at"],
                                    "allow_type_conversions": True,
                                },
                                "val": {"fields": ["val"]},
                            },
                        }
                    },
                }
            }
        }
    )

    cases = [
        ("year", "!=", "2020"),
        ("year", "not between", ["2019", "2020"]),
        ("month", "!=", "2020-12"),
        ("month", "not between", ["2020-11", "2020-12"]),
        ("date", "!=", "2020-12-31"),
        ("date", "not between", ["2020-12-30", "2020-12-31"]),
        ("hour", "!=", "2020-12-31 23:00:00"),
        ("hour", "not between", ["2020-12-31 22:00:00", "2020-12-31 23:00:00"]),
        ("minute", "!=", "2020-12-31 23:59:00"),
        ("minute", "not between", ["2020-12-31 23:58:00", "2020-12-31 23:59:00"]),
    ]
    for field, op, val in cases:
        res = wh.execute(
            metrics=["val"], dimensions=["year"], criteria=[(field, op, val)]
        )
        assert res.df.index.tolist() == [2021], f"Failed for {(field, op, val)}"
        assert res.df.loc[2021, "val"] == 20


def test_sqlite_combined_result_null_wavg_reserved_names_and_deferred_index(tmp_path):
    """Verify SQLiteMemoryCombinedResult masks weights on NULL metric rows,
    quotes SQLite reserved-keyword column names, and defers idx_dims creation."""
    db_path = tmp_path / "sqlite_cr.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            'CREATE TABLE items (id INTEGER PRIMARY KEY, "group" TEXT, sub TEXT, '
            '"order" REAL, weight INTEGER)'
        )
        conn.execute("INSERT INTO items VALUES (1, 'g1', 'a', 10.0, 100)")
        conn.execute("INSERT INTO items VALUES (2, 'g1', 'b', NULL, 100)")

    wh = Warehouse(
        config={
            "dimensions": [
                {
                    "name": "group_formula",
                    "formula": 'UPPER("{group}")',
                }
            ],
            "datasources": {
                "s": {
                    "connect": f"sqlite:///{db_path}",
                    "metrics": [
                        {
                            "name": "order",
                            "type": "Float",
                            "aggregation": "mean",
                            "weighting_metric": "weight",
                            "rounding": 2,
                        },
                        {"name": "weight", "type": "Integer", "aggregation": "sum"},
                    ],
                    "tables": {
                        "main.items": {
                            "type": TableTypes.METRIC,
                            "create_fields": True,
                            "primary_key": ["id"],
                            "columns": {
                                "id": {"fields": ["id"]},
                                "group": {"fields": ["group"]},
                                "sub": {"fields": ["sub"]},
                                "order": {"fields": ["order"]},
                                "weight": {"fields": ["weight"]},
                            },
                        }
                    },
                }
            },
        }
    )

    # Use formula dimension so rows (g1, a) and (g1, b) are aggregated in SQLite
    # combined layer rather than in the datasource query.
    report = Report(wh, metrics=["order"], dimensions=["group_formula"])
    qrs = report._execute_ds_queries(report.queries)
    # Build two separate rows by querying at (group, sub) grain and aggregating in SQLite
    sub_report = Report(wh, metrics=["order", "weight"], dimensions=["group", "sub"])
    sub_qrs = sub_report._execute_ds_queries(sub_report.queries)
    cr = report_module.SQLiteMemoryCombinedResult(
        wh, sub_qrs, ["group", "sub"]
    )
    try:
        # idx_dims must NOT exist right after create_table/load_table
        idx_rows = cr.cursor.execute(
            "SELECT name FROM sqlite_temp_master WHERE type='index' AND name='idx_dims'"
        ).fetchall()
        assert idx_rows == []

        df = cr.get_final_result(
            OrderedDict([("order", wh.get_metric("order"))]),
            OrderedDict([("group", wh.get_dimension("group"))]),
            row_filters=[],
            rollup=None,
            pivot=[],
            order_by=[],
            limit=None,
            limit_first=False,
        )
        # Weight of NULL row (100) must NOT dilute weighted mean from 10.0 to 5.0
        assert df.loc["g1", "order"] == 10.0
    finally:
        cr.clean_up()


def test_debug_gated_sql_formatting_skips_when_warning_level(wh, monkeypatch):
    orig_level = default_logger.level
    sqlformat_calls = []
    sqla_compile_calls = []
    orig_sqlformat = report_module.sqlformat
    orig_sqla_compile = report_module.sqla_compile

    def spy_sqlformat(*args, **kwargs):
        sqlformat_calls.append(1)
        return orig_sqlformat(*args, **kwargs)

    def spy_sqla_compile(*args, **kwargs):
        sqla_compile_calls.append(1)
        return orig_sqla_compile(*args, **kwargs)

    monkeypatch.setattr(report_module, "sqlformat", spy_sqlformat)
    monkeypatch.setattr(report_module, "sqla_compile", spy_sqla_compile)
    default_logger.setLevel(logging.WARNING)
    try:
        # Both DirectCombinedResult (1 query) and SQLiteMemoryCombinedResult (formula metric)
        res1 = wh.execute(metrics=["revenue"], dimensions=["partner_name"])
        res2 = wh.execute(metrics=["rpl"], dimensions=["partner_name"])
        assert not res1.df.empty and not res2.df.empty
        assert sqlformat_calls == []
        assert sqla_compile_calls == []
    finally:
        default_logger.setLevel(orig_level)


def test_report_adhoc_dimension_custom_sorter(wh, tmp_path):
    db_path = tmp_path / "adhoc_sorter.db"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(
            "CREATE TABLE bands (band TEXT PRIMARY KEY, score INTEGER)"
        )
        conn.execute("INSERT INTO bands VALUES ('low', 1)")
        conn.execute("INSERT INTO bands VALUES ('high', 3)")
        conn.execute("INSERT INTO bands VALUES ('medium', 2)")

    adhoc_ds = DataSource(
        "adhoc_sorter_ds",
        config={
            "connect": f"sqlite:///{db_path}",
            "dimensions": [
                {
                    "name": "band",
                    "type": "String(16)",
                    "values": ["high", "medium", "low"],
                    "sorter": "zillion.field.sort_by_value_order",
                }
            ],
            "tables": {
                "main.bands": {
                    "type": TableTypes.METRIC,
                    "create_fields": True,
                    "primary_key": ["band"],
                    "columns": {
                        "band": {"fields": ["band"]},
                        "score": {"fields": ["score"]},
                    },
                }
            },
        },
    )

    res = wh.execute(
        metrics=["score"],
        dimensions=["band"],
        adhoc_datasources=[adhoc_ds],
    )
    assert res.df.index.tolist() == ["high", "medium", "low"]


