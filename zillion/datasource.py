from collections import defaultdict, deque
import datetime
import os
import random
import re
from urllib.parse import urlparse, urlunparse, parse_qs

import pandas as pd
from pandas.io.sql import SQLTable, pandasSQL_builder
import networkx as nx
from ordered_set import OrderedSet
import sqlalchemy as sa

from zillion.configs import (
    load_datasource_config,
    DATASOURCE_NAME_ALLOWED_CHARS,
    DATASOURCE_NAME_ALLOWED_CHARS_STR,
    TableInfo,
    ColumnInfo,
    DataSourceConnectSchema,
    TableConfigSchema,
    default_field_name,
    default_field_display_name,
    table_safe_name,
    is_valid_field_name,
    is_valid_datasource_criteria_conversions,
    is_active,
    EXCLUDE,
)
from zillion.core import *
from zillion.field import (
    DATETIME_CONVERSION_FIELDS,
    Metric,
    Dimension,
    get_table_metrics,
    get_table_fields,
    get_table_field_column,
    get_dialect_type_conversions,
    table_field_allows_grain,
    FieldManagerMixin,
)
from zillion.sql_utils import (
    column_fullname,
    contains_sql_keywords,
    infer_aggregation_and_rounding,
    is_probably_metric,
    get_schema_and_table_name,
    get_schemas,
    filter_dialect_schemas,
    check_metadata_url,
    type_string_to_sa_type,
)

DEFAULT_DB_ENGINE_POOL_SIZE = 10
DEFAULT_DB_ENGINE_MAX_OVERFLOW = 20
SUPPORTED_TEMPORAL_CRITERIA_FIELDS = set(
    ["year", "month", "date", "hour", "minute", "datetime"]
)
TEMPORAL_CONVERSION_FIELD_NAMES = set(
    [
        field.name
        for field in DATETIME_CONVERSION_FIELDS
        if field.name in SUPPORTED_TEMPORAL_CRITERIA_FIELDS
    ]
)
RELATIVE_TEMPORAL_VALUE_RE = re.compile(
    r"^(?:(?P<last>last)\s+)?(?P<count>\d+)\s+"
    r"(?P<unit>day|days|week|weeks|hour|hours|minute|minutes)"
    r"(?:\s+ago)?$",
    re.IGNORECASE,
)


def _iter_criteria_values(value):
    if isinstance(value, (list, tuple)):
        return list(value)
    return [value]


def _shift_month(dt, months=1):
    month_index = (dt.month - 1) + months
    year = dt.year + (month_index // 12)
    month = (month_index % 12) + 1
    return dt.replace(year=year, month=month, day=1)


def _truncate_temporal_point(kind, value):
    if kind == "year":
        return value.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    if kind == "month":
        return value.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if kind == "date":
        return value.replace(hour=0, minute=0, second=0, microsecond=0)
    if kind == "hour":
        return value.replace(minute=0, second=0, microsecond=0)
    if kind == "minute":
        return value.replace(second=0, microsecond=0)
    if kind == "datetime":
        return value.replace(microsecond=0)
    raise ValueError("Unsupported temporal criteria field: %s" % kind)


def _parse_relative_temporal_point(kind, value):
    if not isinstance(value, str):
        return None

    normalized = value.strip().lower()
    now = datetime.datetime.now()

    if normalized == "today":
        return _truncate_temporal_point(kind, now)

    if normalized == "yesterday":
        return _truncate_temporal_point(kind, now - datetime.timedelta(days=1))

    match = RELATIVE_TEMPORAL_VALUE_RE.match(normalized)
    if not match:
        return None

    count = int(match.group("count"))
    unit = match.group("unit")
    delta_kwargs = {}
    if unit in ["day", "days"]:
        delta_kwargs["days"] = count
    elif unit in ["week", "weeks"]:
        delta_kwargs["weeks"] = count
    elif unit in ["hour", "hours"]:
        delta_kwargs["hours"] = count
    elif unit in ["minute", "minutes"]:
        delta_kwargs["minutes"] = count
    else:
        return None

    relative_value = now - datetime.timedelta(**delta_kwargs)
    return _truncate_temporal_point(kind, relative_value)


def _parse_datetime_value(value, fmt):
    if isinstance(value, datetime.datetime):
        return value
    if isinstance(value, datetime.date):
        return datetime.datetime.combine(value, datetime.time())
    text = str(value)
    try:
        return datetime.datetime.strptime(text, fmt)
    except ValueError:
        if fmt == "%Y-%m-%d %H:%M:%S":
            return datetime.datetime.fromisoformat(text)
        raise


def _parse_temporal_point(kind, value):
    relative_value = _parse_relative_temporal_point(kind, value)
    if relative_value is not None:
        return relative_value

    if kind == "year":
        return datetime.datetime(int(value), 1, 1)
    if kind == "month":
        return _parse_datetime_value(value, "%Y-%m")
    if kind == "date":
        return _parse_datetime_value(value, "%Y-%m-%d")
    if kind in ["hour", "minute", "datetime"]:
        return _parse_datetime_value(value, "%Y-%m-%d %H:%M:%S")
    raise ValueError("Unsupported temporal criteria field: %s" % kind)


def _temporal_point_upper_bound(kind, value):
    start = _parse_temporal_point(kind, value)
    if kind == "year":
        return start.replace(year=start.year + 1)
    if kind == "month":
        return _shift_month(start, 1)
    if kind == "date":
        return start + datetime.timedelta(days=1)
    if kind == "hour":
        return start + datetime.timedelta(hours=1)
    if kind == "minute":
        return start + datetime.timedelta(minutes=1)
    if kind == "datetime":
        return start
    raise ValueError("Unsupported temporal criteria field: %s" % kind)


def _criteria_to_temporal_clauses(kind, op, value):
    if op == "=":
        if kind == "datetime":
            return [("=", _parse_temporal_point(kind, value))]
        return [
            (">=", _parse_temporal_point(kind, value)),
            ("<", _temporal_point_upper_bound(kind, value)),
        ]
    if op == "!=":
        if kind == "datetime":
            return [("!=", _parse_temporal_point(kind, value))]
        return [
            (
                "not_in_half_open",
                [
                    _parse_temporal_point(kind, value),
                    _temporal_point_upper_bound(kind, value),
                ],
            )
        ]
    if op == ">":
        if kind == "datetime":
            return [(">", _parse_temporal_point(kind, value))]
        return [(">=", _temporal_point_upper_bound(kind, value))]
    if op == ">=":
        return [(">=", _parse_temporal_point(kind, value))]
    if op == "<":
        return [("<", _parse_temporal_point(kind, value))]
    if op == "<=":
        if kind == "datetime":
            return [("<=", _parse_temporal_point(kind, value))]
        return [("<", _temporal_point_upper_bound(kind, value))]
    if op == "between":
        return [
            (">=", _parse_temporal_point(kind, value[0])),
            (
                "<" if kind != "datetime" else "<=",
                _temporal_point_upper_bound(kind, value[1])
                if kind != "datetime"
                else _parse_temporal_point(kind, value[1]),
            ),
        ]
    if op == "not between":
        if kind == "datetime":
            return [
                (
                    "not between",
                    [
                        _parse_temporal_point(kind, value[0]),
                        _parse_temporal_point(kind, value[1]),
                    ],
                )
            ]
        return [
            (
                "not_in_half_open",
                [
                    _parse_temporal_point(kind, value[0]),
                    _temporal_point_upper_bound(kind, value[1]),
                ],
            )
        ]
    if op == "in":
        return [("in", [_parse_temporal_point(kind, x) for x in value])]
    if op == "not in":
        return [("not in", [_parse_temporal_point(kind, x) for x in value])]
    return None


def _update_lower_bound(summary, value, inclusive):
    current = summary["lower"]
    if current is None:
        summary["lower"] = (value, inclusive)
        return
    current_value, current_inclusive = current
    if value > current_value or (
        value == current_value and not inclusive and current_inclusive
    ):
        summary["lower"] = (value, inclusive)


def _update_upper_bound(summary, value, inclusive):
    current = summary["upper"]
    if current is None:
        summary["upper"] = (value, inclusive)
        return
    current_value, current_inclusive = current
    if value < current_value or (
        value == current_value and not inclusive and current_inclusive
    ):
        summary["upper"] = (value, inclusive)


def _value_matches_bounds(summary, value):
    lower = summary["lower"]
    if lower:
        lower_value, lower_inclusive = lower
        if value < lower_value or (value == lower_value and not lower_inclusive):
            return False
    upper = summary["upper"]
    if upper:
        upper_value, upper_inclusive = upper
        if value > upper_value or (value == upper_value and not upper_inclusive):
            return False
    return True


def _filter_exact_values(summary):
    if summary["exact_values"] is None:
        return
    summary["exact_values"] = {
        value
        for value in summary["exact_values"]
        if _value_matches_bounds(summary, value)
    }


def _apply_clause_to_summary(summary, op, value):
    if op == "=":
        exact_values = set(_iter_criteria_values(value))
        if summary["exact_values"] is None:
            summary["exact_values"] = exact_values
        else:
            summary["exact_values"] &= exact_values
        _filter_exact_values(summary)
        return True
    if op == "in":
        exact_values = set(value)
        if summary["exact_values"] is None:
            summary["exact_values"] = exact_values
        else:
            summary["exact_values"] &= exact_values
        _filter_exact_values(summary)
        return True
    if op == ">":
        _update_lower_bound(summary, value, False)
        _filter_exact_values(summary)
        return True
    if op == ">=":
        _update_lower_bound(summary, value, True)
        _filter_exact_values(summary)
        return True
    if op == "<":
        _update_upper_bound(summary, value, False)
        _filter_exact_values(summary)
        return True
    if op == "<=":
        _update_upper_bound(summary, value, True)
        _filter_exact_values(summary)
        return True
    if op == "between":
        _update_lower_bound(summary, value[0], True)
        _update_upper_bound(summary, value[1], True)
        _filter_exact_values(summary)
        return True
    return False


def _lower_bound_implies(summary, limit_value, limit_inclusive):
    lower = summary["lower"]
    if not lower:
        return False
    request_value, request_inclusive = lower
    if request_value > limit_value:
        return True
    if request_value < limit_value:
        return False
    if limit_inclusive:
        return True
    return not request_inclusive


def _upper_bound_implies(summary, limit_value, limit_inclusive):
    upper = summary["upper"]
    if not upper:
        return False
    request_value, request_inclusive = upper
    if request_value < limit_value:
        return True
    if request_value > limit_value:
        return False
    if limit_inclusive:
        return True
    return not request_inclusive


def _all_exact_values_match(summary, predicate):
    exact_values = summary["exact_values"]
    if exact_values is None:
        return None
    return all(predicate(value) for value in exact_values)


def _get_table_field_column_if_present(table, field_name):
    """Return the supporting column for a field if it exists on the table."""
    if field_name not in get_table_fields(table):
        return None
    return get_table_field_column(table, field_name)


def entity_name_from_file(filename):
    return os.path.basename(filename.split("?")[0]).split(".")[0]


def get_ds_config_context(name):
    """Helper to get datasource context from the zillion config"""
    return zillion_config.get("DATASOURCE_CONTEXTS", {}).get(name, {})


def populate_url_context(url, ds_name):
    """Helper to do variable replacement in URLs"""
    ds_config_context = get_ds_config_context(ds_name)
    if get_string_format_args(url):
        url = url.format(**ds_config_context)
    return url


def get_engine_extra_kwargs(url):
    """Get the extra kwargs for the SQLAlchemy engine based on the URL"""
    if "sqlite" in url:
        return {}

    return {
        "pool_size": zillion_config.get(
            "DB_ENGINE_POOL_SIZE", DEFAULT_DB_ENGINE_POOL_SIZE
        ),
        "max_overflow": zillion_config.get(
            "DB_ENGINE_MAX_OVERFLOW", DEFAULT_DB_ENGINE_MAX_OVERFLOW
        ),
    }


def connect_url_to_metadata(url, ds_name=None):
    """Create a bound SQLAlchemy MetaData object from a database URL. The
    ds_name param is used to determine datasource config context for variable
    substitution."""
    if ds_name:
        url = populate_url_context(url, ds_name)
    check_metadata_url(url)
    metadata = sa.MetaData()
    metadata.bind = sa.create_engine(
        url,
        pool_pre_ping=True,
        **get_engine_extra_kwargs(url),
    )
    return metadata


def parse_replace_after(replace_after):
    """Parse a case-insensitive interval string of the format "number interval".
    The number may be a float, and the inverval options are: seconds, minutes,
    hours, days, weeks.
    """
    parts = replace_after.lower().strip().split()
    raiseifnot(
        len(parts) == 2,
        "Invalid replace_after format: '%s' expected: 'number interval'",
    )

    multipliers = dict(
        seconds=1, minutes=60, hours=60 * 60, days=24 * 60 * 60, weeks=7 * 24 * 60 * 60
    )

    try:
        num = float(parts[0])
    except ValueError:
        raise ZillionException("Invalid replace_after numeric value: %s" % parts[0])

    try:
        multiplier = multipliers[parts[1]]
    except KeyError:
        raise ZillionException("Invalid replace_after interval value: %s" % parts[1])

    return num * multiplier


def data_url_to_metadata(
    data_url,
    ds_name,
    if_exists=IfFileExistsModes.FAIL,
    replace_after=DEFAULT_REPLACE_AFTER,
):
    """Create a bound SQLAlchemy MetaData object from a data URL. The ds_name
    param is used to determine datasource config context for variable
    substitution."""
    dbfile = get_adhoc_datasource_filename(ds_name)

    skip = False
    if os.path.isfile(dbfile):
        raiseif(if_exists == IfFileExistsModes.FAIL, "File %s already exists" % dbfile)
        if if_exists == IfFileExistsModes.IGNORE:
            skip = True
        if if_exists == IfFileExistsModes.REPLACE_AFTER:
            seconds = parse_replace_after(replace_after)
            if get_time_since_modified(dbfile) < seconds:
                skip = True

    if not skip:
        data_url = populate_url_context(data_url, ds_name)
        f = download_file(data_url, outfile=dbfile)

    connect_url = get_adhoc_datasource_url(ds_name)
    engine = sa.create_engine(
        connect_url,
        echo=False,
        pool_pre_ping=True,
        **get_engine_extra_kwargs(connect_url),
    )
    metadata = sa.MetaData()
    metadata.bind = engine
    return metadata


def metadata_from_connect(connect, ds_name):
    """Create a bound SQLAlchemy MetaData object from a "connect" param. The
    connect value may be a connection string or a DataSourceConnectSchema dict.
    See the DataSourceConnectSchema docs for more details on that format."""
    if isinstance(connect, str):
        return connect_url_to_metadata(connect, ds_name=ds_name)

    schema = DataSourceConnectSchema()
    connect = schema.load(connect)
    func = import_object(connect["func"])
    params = connect.get("params", {})
    result = func(ds_name, **params)
    raiseifnot(
        isinstance(result, sa.MetaData),
        "Connect function did not return a MetaData object: %s" % result,
    )
    raiseifnot(
        result.is_bound(),
        "Connect function did not return a bound MetaData object: %s" % result,
    )
    return result


def _engine_has_table(engine, table_name, schema=None):
    """Check whether a table exists across SQLAlchemy 1.3 and 1.4+."""
    inspector = sa.inspect(engine)
    if hasattr(inspector, "has_table"):
        return inspector.has_table(table_name, schema=schema)
    return engine.has_table(table_name, schema=schema)


def reflect_metadata(metadata, reflect_only=None):
    """Reflect the metadata object from the connection. If reflect_only is
    passed, reflect only the tables specified in that list"""

    raiseifnot(metadata.is_bound(), "MetaData must be bound to an engine")
    only_schema_tables = defaultdict(list)
    only_tables = []

    if reflect_only:
        for table_name in reflect_only:
            schema, table_name = get_schema_and_table_name(table_name)
            if schema:
                only_schema_tables[schema].append(table_name)
            else:
                only_tables.append(table_name)

    dialect = metadata.bind.dialect.name
    schemas = get_schemas(metadata.bind)
    schemas = filter_dialect_schemas(schemas, dialect)

    for schema in schemas:
        if reflect_only:
            only = list(only_schema_tables.get(schema, []))
            if only_tables:
                only.extend(only_tables)
            if not only:
                continue
            metadata.reflect(schema=schema, views=True, only=only)
        else:
            metadata.reflect(schema=schema, views=True)


def get_adhoc_datasource_filename(ds_name):
    """Get the filename where the adhoc datasource will be located"""
    dir_name = zillion_config["ADHOC_DATASOURCE_DIRECTORY"]
    return "%s/%s.db" % (dir_name, ds_name)


def get_adhoc_datasource_url(ds_name):
    """Get a connection URL for the datasource"""
    return "sqlite:///%s" % get_adhoc_datasource_filename(ds_name)


def url_connect(
    ds_name,
    connect_url=None,
    data_url=None,
    if_exists=IfFileExistsModes.FAIL,
    replace_after=DEFAULT_REPLACE_AFTER,
):
    """A URL-based datasource connector. This is meant to be used as the "func"
    value of a DataSourceConnectSchema. Only one of connect_url or data_url may
    be specified.

    **Parameters:**

    * **ds_name** - (*str*) The name of the datasource to get a connection for
    * **connect_url** - (*str, optional*) If a connect_url is passed, it will
    create a bound MetaData object from that connection string.
    * **data_url** - (*str, optional*) If a data_url is passed, it will first
    download that data (or make sure it is already downloaded) and then create a
    connection to that data file, which is assumed to be a SQLite database. The
    name of the database file will be based on the name of the datasource passed
    in.
    * **if_exists** - (*str, optional*) If a data_url is in use, this will
    control handling of existing data under the same filename. If "fail", an
    exception will be raised if the file already exists. If "ignore", it will
    skip downloading the file if it exists. If "replace", it will create or
    replace the file. If "replace_after" it will check the age of the file and
    replace it after the age interval provided in the `replace_after` param.
    * **replace_after** - (*str, optional*) If `if_exists` is "replace_after, use
    this value to determine the age threshold. The format is "number interval",
    where the number may be an int or float and the interval options are: seconds,
    minutes, hours, days, weeks. Note that this only occurs when `url_connect` is
    called, which is typically on datasource init; it does not replace itself
    periodically while the datasource is instantiated.

    """
    raiseif(connect_url and data_url, "Only one of connect_url or data_url may be set")
    raiseifnot(connect_url or data_url, "One of connect_url or data_url must be set")
    if if_exists and data_url:
        raiseifnot(
            if_exists in IfFileExistsModes, "Invalid if_exists value: %s" % if_exists
        )

    if data_url:
        return data_url_to_metadata(
            data_url, ds_name, if_exists=if_exists, replace_after=replace_after
        )

    return connect_url_to_metadata(connect_url, ds_name=ds_name)


class TableSet(PrintMixin):
    """A set of tables in a datasource that can meet a grain and provide target
    fields.

    **Parameters:**

    * **datasource** - (*DataSource*) The DataSource containing all tables
    * **ds_table** - (*Table*) A table containing a desired metric or dimension
    * **join** - (*Join*) A join to related tables that satisfies the grain and
    provides the target fields
    * **grain** - (*list of str*) A list of dimensions that must be supported by
    the join
    * **target_fields** - (*list of str*) A list of fields being targeted

    """

    repr_attrs = ["datasource", "join", "grain", "target_fields"]

    @initializer
    def __init__(self, datasource, ds_table, join, grain, target_fields):
        pass

    def get_covered_metrics(self, wh):
        """Get a list of metrics covered by this table set

        **Parameters:**

        * **wh** - (*Warehouse*) The warehouse to use as a reference for metric
        fields

        **Returns:**

        (*list of str*) - A list of metric names covered in this TableSet

        """
        adhoc_dses = []
        if self.datasource.name not in wh.datasource_names:
            adhoc_dses = [self.datasource]
        covered_metrics = get_table_metrics(wh, self.ds_table, adhoc_fms=adhoc_dses)
        return covered_metrics

    def get_covered_fields(self):
        """Get a list of all covered fields in this table set"""
        return get_table_fields(self.ds_table)

    def __len__(self):
        if not self.join:
            return 1
        return len(self.join.table_names)


class JoinPart(PrintMixin):
    """A part of a join that defines a join between two particular tables"""

    repr_attrs = ["datasource", "table_names", "join_fields"]

    @initializer
    def __init__(self, datasource, table_names, join_fields):
        pass


class Join(PrintMixin):
    """Represents a join (potentially multi-part) that will be part of a
    query

    **Parameters:**

    * **join_parts** - (*list of JoinParts*) A list of JoinParts that will
    make up a single Join
    * **field_map** - (*dict*) The requested fields this join is meant to
    satisfy

    """

    repr_attrs = ["datasource", "table_names", "field_map"]

    @initializer
    def __init__(self, join_parts, field_map):
        """Initialize the Join from the given join parts"""
        self.datasource = None
        self.table_names = OrderedSet()
        for join_part in self.join_parts:
            self.add_join_part_tables(join_part)

    def __key(self):
        return tuple(self.table_names)

    def __hash__(self):
        return hash(self.__key())

    def __eq__(self, other):
        return isinstance(self, type(other)) and self.__key() == other.__key()

    def __len__(self):
        return len(self.table_names)

    def add_join_part_tables(self, join_part):
        """Add tables from join parts to the table list"""
        if not self.datasource:
            self.datasource = join_part.datasource
        else:
            raiseifnot(
                join_part.datasource.name == self.datasource.name,
                (
                    "Can not form %s using join_parts from different datasources"
                    % self.__class__
                ),
            )
        for table_name in join_part.table_names:
            self.table_names.add(table_name)

    def copy(self):
        """Return a shallow copy of this Join with independent mutable containers."""
        return self.__class__(list(self.join_parts), dict(self.field_map))

    def get_covered_fields(self):
        """Generate a list of all possible fields this can cover"""
        fields = set()
        for table_name in self.table_names:
            table = self.datasource.metadata.tables[table_name]
            covered_fields = self.datasource._get_table_fields(table)
            fields |= covered_fields
        return fields

    def add_field(self, field):
        """Denote that this field is covered in this join"""
        raiseif(field in self.field_map, "Field %s is already in field map" % field)
        for table_name in self.table_names:
            table = self.datasource.metadata.tables[table_name]
            column = self.datasource._get_table_field_column_if_present(table, field)
            if column is not None:
                self.field_map[field] = column
                return
        raise ZillionException(
            "Field %s is not in any join tables: %s" % (field, self.table_names)
        )

    def add_fields(self, fields):
        """Add multiple fields as covered in this join"""
        for field in fields:
            if field not in self.field_map:
                self.add_field(field)

    def join_parts_for_table(self, table_name):
        """Get a list of JoinParts that reference a particular table"""
        return [jp for jp in self.join_parts if table_name in jp.table_names]

    def join_fields_for_table(self, table_name):
        """Get a list of join fields for a particular table in the join"""
        result = set()
        for jp in self.join_parts_for_table(table_name):
            if jp.join_fields:
                result |= set(jp.join_fields)
        return result

    @classmethod
    def combine(cls, join1, join2):
        """Create a new Join object that combines the parts and fields of the given joins"""
        raiseifnot(
            join1.datasource == join2.datasource,
            "Can not combine joins from different datasources",
        )
        new_join = cls(
            [x for x in join1.join_parts], {k: v for k, v in join1.field_map.items()}
        )

        for join_part in join2.join_parts:
            new_join.add_join_part_tables(join_part)
            new_join.join_parts.append(join_part)

        for field in join2.field_map:
            if field not in new_join.field_map:
                new_join.add_field(field)

        return new_join


def join_from_path(ds, path, field_map=None):
    """Given a path in the datasource graph, get the corresponding Join

    **Parameters:**

    * **ds** - (*DataSource*) The datasource for the join
    * **path** - (*list of str*) A list of tables that form a join path
    * **field_map** - (*dict, optional*) Passed through to Join init

    **Returns:**

    (*Join*) - A Join between all tables in the path

    """
    join_parts = []
    if len(path) == 1:
        # A placeholder join that is really just a single table
        join_part = JoinPart(ds, path, None)
        join_parts.append(join_part)
    else:
        for i, node in enumerate(path):
            if i == (len(path) - 1):
                break
            start, end = path[i], path[i + 1]
            edge = ds._graph.edges[start, end]
            join_part = JoinPart(ds, [start, end], edge["join_fields"])
            join_parts.append(join_part)
    return Join(join_parts, field_map=field_map)


class NeighborTable(PrintMixin):
    """Represents a neighboring node in the datasource graph"""

    repr_attrs = ["table_name", "join_fields"]

    @initializer
    def __init__(self, table, join_fields):
        self.table_name = table.fullname


class DataSource(FieldManagerMixin, PrintMixin):
    """A component of a warehouse that houses one or more related tables

    **Parameters:**

    * **name** - (*str*) The name of the datasource
    * **metadata** - (*SQLAlchemy metadata, optional*) A SQLAlchemy metadata
    object that may have zillion configuration information defined in the table
    and column `info.zillion` attribute
    * **config** - (*dict, str, or buffer, optional*) A dict adhering to the
    DataSourceConfigSchema or a file location to load the config from
    """

    repr_attrs = ["name"]

    def __init__(self, name, metadata=None, config=None):
        self.name = self._check_or_create_name(name)
        self._metrics = {}
        self._dimensions = {}
        self._graph = None
        self._table_fields = {}
        self._table_field_columns = {}
        self._field_to_columns = {}
        self._field_to_tables = {}
        self._reachable_fields = {}
        self._join_cache = {}
        self.prefix_with = None
        reflect = False

        if config:
            config = load_datasource_config(config)
        else:
            config = {}

        connect = config.get("connect", None)

        raiseifnot(metadata or connect, "You must pass metadata or config->connect")
        raiseif(
            connect and metadata,
            "Only one of metadata or config->connect may be specified",
        )

        if connect:
            self.metadata = metadata_from_connect(connect, self.name)
            reflect = True
        else:
            raiseifnot(
                isinstance(metadata, sa.MetaData),
                "Invalid MetaData object: %s" % metadata,
            )
            self.metadata = metadata
            raiseifnot(
                self.metadata.bind,
                "MetaData object must have a bind (engine) attribute specified",
            )

        self.apply_config(config, reflect=reflect)

    @property
    def metric_tables(self):
        """A mapping of metric table names to table objects"""
        return {
            table_name: table
            for table_name, table in self.metadata.tables.items()
            if is_active(table) and table.zillion.type == TableTypes.METRIC
        }

    @property
    def dimension_tables(self):
        """A dimension of metric table names to table objects"""
        return {
            table_name: table
            for table_name, table in self.metadata.tables.items()
            if is_active(table) and table.zillion.type == TableTypes.DIMENSION
        }

    def has_table(self, table, check_active=True):
        """Check whether the table is in this datasource's metadata

        **Parameters:**

        * **table** - (*SQLAlchemy Table*) A SQLAlchemy table
        * **check_active** - (*bool, optional*) If true, check that the table
        is active

        **Returns:**

        (*bool*) - True if the table's fullname is in the metadata.tables map

        """
        if isinstance(table, str):
            name = table
        else:
            name = table.fullname
        if name not in self.metadata.tables:
            return False
        if not check_active:
            return True
        return is_active(self.metadata.tables[name])

    def get_table(self, fullname, check_active=True):
        """Get the table object from the datasource's metadata

        **Parameters:**

        * **fullname** - (*str*) The full name of the table
        * **check_active** - (*bool, optional*) If true, check that the table


        **Returns:**

        (*Table*) - The SQLAlchemy table object from the metadata

        """
        table = self.metadata.tables[fullname]
        if check_active and not is_active(table):
            raise ZillionException("Table %s is not active" % fullname)
        return table

    def _get_table_fields(self, table):
        cached = self._table_fields.get(table.fullname)
        if cached is not None:
            return cached
        return get_table_fields(table)

    def _get_table_field_column_if_present(self, table, field_name):
        col_map = self._table_field_columns.get(table.fullname)
        if col_map is not None:
            return col_map.get(field_name)
        return _get_table_field_column_if_present(table, field_name)

    def get_tables_with_field(self, field_name, table_type=None):
        """Get a list of Tables that have a field

        **Parameters:**

        * **field_name** - (*str*) The name of the field to check for
        * **table_type** - (*str, optional*) Check only this TableType

        **Returns:**

        (*list*) - A list of Table objects

        """
        if self._field_to_tables:
            tables = self._field_to_tables.get(field_name, ())
            if table_type:
                return [t for t in tables if t.zillion.type == table_type]
            return list(tables)

        tables = []
        for table in self.metadata.tables.values():
            if not is_active(table):
                continue
            if table_type and table.zillion.type != table_type:
                continue
            if field_name in get_table_fields(table):
                tables.append(table)
        return tables

    def get_metric_tables_with_metric(self, metric_name):
        """Get a list of metric table objects with the given metric"""
        return self.get_tables_with_field(metric_name, table_type=TableTypes.METRIC)

    def get_dim_tables_with_dim(self, dim_name):
        """Get a list of dimension table objects with the given dimension"""
        return self.get_tables_with_field(dim_name, table_type=TableTypes.DIMENSION)

    def get_columns_with_field(self, field_name):
        """Get a list of column objects that support a field"""
        if self._field_to_columns:
            return list(self._field_to_columns.get(field_name, ()))

        columns = []
        for table in self.metadata.tables.values():
            if not is_active(table):
                continue

            for col in table.c:
                if not is_active(col):
                    continue
                if field_name in col.zillion.get_field_names():
                    columns.append(col)
        return columns

    def apply_config(self, config, reflect=False):
        """Apply a datasource config to this datasource's metadata. This will
        also ensure zillion info is present on the metadata, populate global
        fields, and rebuild the datasource graph.

        **Parameters:**

        * **config** - (*dict*) The datasource config to apply
        * **reflect** - (*bool, optional*) If true, use SQLAlchemy to reflect
        the database. Table-level reflection will also occur if any tables are
        created from data URLs

        """
        raiseifnot(self.metadata, "apply_config called with no datasource metadata")

        reflect_only = None
        adhoc_tables = self._load_adhoc_tables(config)
        if adhoc_tables and not reflect:
            reflect = True
            reflect_only = adhoc_tables

        if reflect:
            reflect_metadata(self.metadata, reflect_only=reflect_only)
            if config.get("tables", None):
                # HACK: Backup in case the engine in use does not support reflection,
                # such as certain versions of duckdb_engine
                for table_name in config["tables"].keys():
                    if contains_sql_keywords(table_name):
                        raise DisallowedSQLException(
                            f"Table name %s contains SQL keywords: {table_name}"
                        )
                    if table_name not in self.metadata.tables:
                        dbg(f"Manually reflecting missing table: {table_name}")
                        schema, name = get_schema_and_table_name(table_name)
                        sa.Table(
                            name,
                            self.metadata,
                            schema=schema,
                            autoload_with=self.metadata.bind,
                        )

        if config.get("tables", None):
            self._apply_table_configs(config["tables"])

        self._ensure_metadata_info()

        if not config.get("skip_conversion_fields", False):
            self._add_conversion_fields()

        self.prefix_with = config.get("prefix_with", None)

        self._table_fields = {}
        self._table_field_columns = {}
        self._field_to_columns = {}
        self._field_to_tables = {}
        self._reachable_fields = {}
        self._join_cache = {}
        self._populate_fields(config)
        self._invalidate_field_cache()

        self._build_graph()

    def find_neighbor_tables(self, table):
        """Find tables that can be joined to or are parents of the given table

        **Parameters:**

        * **table** - (*SQLAlchemy Table*) The table to find neighbors for

        **Returns:**

        (*list*) - A list of NeighborTables

        """
        neighbor_tables = []
        fields = get_table_fields(table)

        def check_pk_fields(pk_fields, t, ttype):
            for pk_field in pk_fields:
                raiseifnot(
                    pk_field in fields,
                    (
                        "Table %s is %s of %s but primary key %s is not in both"
                        % (t.fullname, ttype, table.fullname, pk_fields)
                    ),
                )

        if table.zillion.type == TableTypes.METRIC:
            # Find dimension tables whose primary key is contained in the
            # metric table
            for dim_table in self.dimension_tables.values():
                dt_pk_fields = dim_table.zillion.primary_key
                can_join = True
                for field in dt_pk_fields:
                    if field not in fields:
                        can_join = False
                        break
                if can_join:
                    neighbor_tables.append(NeighborTable(dim_table, dt_pk_fields))

        # Add parent table if present
        parent_name = table.zillion.parent
        if parent_name:
            try:
                parent = self.metadata.tables[parent_name]
            except KeyError:
                raise AssertionError(
                    "Parent %s of %s not defined" % (parent_name, table.fullname)
                )

            pk_fields = parent.zillion.primary_key
            check_pk_fields(pk_fields, parent, "parent")
            neighbor_tables.append(NeighborTable(parent, pk_fields))

            if parent.zillion.type == TableTypes.DIMENSION and parent.zillion.siblings:
                # Add parent dimension sibling tables if present
                for sibling_name in parent.zillion.siblings:
                    try:
                        sibling = self.metadata.tables[sibling_name]
                    except KeyError:
                        raise AssertionError(
                            "Sibling %s of %s not defined"
                            % (sibling_name, parent.fullname)
                        )

                    raiseifnot(
                        sibling.zillion.type == TableTypes.DIMENSION,
                        "Sibling tables can only be dimension tables",
                    )
                    pk_fields = sibling.zillion.primary_key
                    check_pk_fields(pk_fields, sibling, "sibling")
                    neighbor_tables.append(NeighborTable(sibling, pk_fields))

        return neighbor_tables

    def find_descendent_tables(self, table):
        """Find graph descendents of the table"""
        return nx.descendants(self._graph, table.fullname)

    def _get_valid_first_hops(self, table):
        """Return outgoing neighbor table names from `table` that do not use
        any of `table`'s incomplete_dimensions, preferring neighbors that share
        `table`'s primary key."""
        table_name = table.fullname
        incomplete_dims = set(table.zillion.incomplete_dimensions or [])
        main_pk = table.zillion.primary_key
        pk_hops = []
        other_hops = []
        for nbr in self._graph.successors(table_name):
            if incomplete_dims:
                edge_fields = self._graph.edges[table_name, nbr]["join_fields"]
                if incomplete_dims & set(edge_fields):
                    continue
            if (
                main_pk
                and self.get_table(nbr, check_active=False).zillion.primary_key
                == main_pk
            ):
                pk_hops.append(nbr)
            else:
                other_hops.append(nbr)
        return pk_hops + other_hops

    def _get_table_priority(self, table_name):
        table = self.get_table(table_name, check_active=False)
        priority = getattr(table.zillion, "priority", 1)
        return 1 if priority is None else priority

    def _get_join_fact_dim_tables(self, join):
        """Return dimension table names entered directly from a metric table."""
        fact_dims = set()
        for jp in join.join_parts:
            if len(jp.table_names) == 2:
                src, dst = jp.table_names
                if (
                    self.get_table(src, check_active=False).zillion.type
                    == TableTypes.METRIC
                    and self.get_table(dst, check_active=False).zillion.type
                    == TableTypes.DIMENSION
                ):
                    fact_dims.add(dst)
        return fact_dims

    def _get_path_fact_dim_count(self, path):
        fact_dims = set()
        for src, dst in zip(path, path[1:]):
            if (
                self.get_table(src, check_active=False).zillion.type
                == TableTypes.METRIC
                and self.get_table(dst, check_active=False).zillion.type
                == TableTypes.DIMENSION
            ):
                fact_dims.add(dst)
        return len(fact_dims)

    def _join_combo_rank_key(self, combo):
        """Rank join combinations by fewest tables, lowest table priority sum,
        fewest metric->dimension attachments (favoring dim->parent hierarchies),
        and fewest separate join branches."""
        table_names = set()
        fact_dims = set()
        for join, _ in combo:
            table_names |= set(join.table_names)
            fact_dims |= self._get_join_fact_dim_tables(join)
        priority_sum = sum(self._get_table_priority(t) for t in table_names)
        return (len(table_names), priority_sum, len(fact_dims), len(combo))

    def _shortest_path_to_dimension(self, table, dimension, valid_first_hops):
        """Find the best shortest valid join path from `table` to any table
        providing `dimension` using level-by-level BFS."""
        dim_columns = self.get_columns_with_field(dimension)
        dim_column_table_map = {c.table.fullname: c for c in dim_columns}
        if not dim_column_table_map:
            return None

        start = table.fullname
        if start in dim_column_table_map:
            return join_from_path(
                self, [start], field_map={dimension: dim_column_table_map[start]}
            )

        main_pk = table.zillion.primary_key

        def path_rank(path):
            first_hop_pk = (
                len(path) > 1
                and bool(main_pk)
                and self.get_table(path[1], check_active=False).zillion.primary_key
                == main_pk
            )
            return (
                0 if first_hop_pk else 1,
                sum(self._get_table_priority(t) for t in path),
                self._get_path_fact_dim_count(path),
            )

        closed = {start}
        current_level = {}
        matches = []
        for nbr in valid_first_hops:
            if nbr in closed:
                continue
            path = [start, nbr]
            rank = path_rank(path)
            if nbr in dim_column_table_map:
                matches.append((rank, path))
            elif nbr not in current_level or rank < current_level[nbr][0]:
                current_level[nbr] = (rank, path)

        if matches:
            best_path = min(matches, key=lambda item: item[0])[1]
            return join_from_path(
                self,
                best_path,
                field_map={dimension: dim_column_table_map[best_path[-1]]},
            )

        while current_level:
            closed |= set(current_level.keys())
            next_level = {}
            matches = []
            for _, path in current_level.values():
                curr = path[-1]
                for nbr in self._graph.successors(curr):
                    if nbr in closed:
                        continue
                    next_path = path + [nbr]
                    rank = path_rank(next_path)
                    if nbr in dim_column_table_map:
                        matches.append((rank, next_path))
                    elif nbr not in next_level or rank < next_level[nbr][0]:
                        next_level[nbr] = (rank, next_path)
            if matches:
                best_path = min(matches, key=lambda item: item[0])[1]
                return join_from_path(
                    self,
                    best_path,
                    field_map={dimension: dim_column_table_map[best_path[-1]]},
                )
            current_level = next_level

        return None

    def _get_active_subgraph_nodes(self, table, missing_grain, valid_first_hops):
        """Restrict the join search graph to nodes reachable from `table` that
        can also reach at least one target table for `missing_grain`."""
        start = table.fullname
        forward_nodes = {start}
        queue = deque()
        for nbr in valid_first_hops:
            if nbr not in forward_nodes:
                forward_nodes.add(nbr)
                queue.append(nbr)
        while queue:
            curr = queue.popleft()
            for nbr in self._graph.successors(curr):
                if nbr not in forward_nodes:
                    forward_nodes.add(nbr)
                    queue.append(nbr)

        target_nodes = set()
        for dim in missing_grain:
            dim_targets = {
                c.table.fullname
                for c in self.get_columns_with_field(dim)
                if c.table.fullname in forward_nodes
            }
            if not dim_targets:
                return None
            target_nodes |= dim_targets

        active_nodes = set(target_nodes)
        rev_queue = deque(target_nodes)
        valid_first_hop_set = set(valid_first_hops)
        while rev_queue:
            curr = rev_queue.popleft()
            for pred in self._graph.predecessors(curr):
                if pred not in forward_nodes or pred in active_nodes:
                    continue
                if pred == start and curr not in valid_first_hop_set:
                    continue
                active_nodes.add(pred)
                rev_queue.append(pred)

        active_nodes.add(start)
        return active_nodes

    def get_possible_joins(self, table, grain, return_all_candidates=False):
        """This takes a given table (usually a metric table) and tries to find
        one or more joins to each dimension of the grain. It's possible some of
        these joins satisfy other parts of the grain too which leaves room for
        consolidation, but it's also possible to have it generate independent,
        non-overlapping joins to meet the grain.

        **Parameters:**

        * **table** - (*SQLAlchemy Table*) Table to analyze for joins to grain
        * **grain** - (*iterable*) An iterable of dimension names that the given
        table must join to
        * **return_all_candidates** - (*bool, optional*) If True, return all
        candidate joins ordered by table count rather than only the shortest.

        **Returns:**

        (*dict*) - A mapping of Join -> covered dimension set

        """
        raiseifnot(
            self.has_table(table),
            "Could not find table %s in datasource %s" % (table.fullname, self.name),
        )

        if not grain:
            dbg("No grain specified, ignoring joins")
            return None

        grain_set = set(grain)
        table_fields = self._get_table_fields(table)
        missing_grain = grain_set - table_fields

        if not missing_grain:
            field_map = {
                dim: self._get_table_field_column_if_present(table, dim)
                for dim in grain_set
            }
            return {join_from_path(self, [table.fullname], field_map=field_map): set(grain_set)}

        reachable = self._reachable_fields.get(table.fullname)
        if reachable is not None and not missing_grain.issubset(reachable):
            dbg(
                "table %s can not satisfy missing grain %s"
                % (table.fullname, missing_grain - reachable)
            )
            return None

        cache_key = (
            table.fullname,
            frozenset(grain_set),
            bool(return_all_candidates),
            zillion_config.get("DATASOURCE_MAX_JOINS", None),
            zillion_config.get("DATASOURCE_MAX_JOIN_CANDIDATES", None),
        )
        if cache_key in self._join_cache:
            cached = self._join_cache[cache_key]
            if cached is None:
                return None
            return {join.copy(): set(dims) for join, dims in cached}

        valid_first_hops = self._get_valid_first_hops(table)

        if len(missing_grain) == 1 and not return_all_candidates:
            only_dim = next(iter(missing_grain))
            join = self._shortest_path_to_dimension(table, only_dim, valid_first_hops)
            if not join:
                dbg(
                    "table %s can not satisfy dimension %s"
                    % (table.fullname, only_dim)
                )
                self._join_cache[cache_key] = None
                return None
            join.add_fields(grain_set)
            cached = [(join.copy(), frozenset(grain_set))]
            self._join_cache[cache_key] = cached
            return {join: set(grain_set)}

        active_nodes = self._get_active_subgraph_nodes(
            table, missing_grain, valid_first_hops
        )
        if not active_nodes:
            self._join_cache[cache_key] = None
            return None

        possible_dim_joins = {}
        for dimension in missing_grain:
            dim_joins = self._find_joins_to_dimension(
                table,
                dimension,
                active_nodes=active_nodes,
                valid_first_hops=valid_first_hops,
            )
            if not dim_joins:
                dbg(
                    "table %s can not satisfy dimension %s"
                    % (table.fullname, dimension)
                )
                self._join_cache[cache_key] = None
                return None

            possible_dim_joins[dimension] = dim_joins

        possible_joins = self._consolidate_field_joins(
            table,
            missing_grain,
            possible_dim_joins,
            full_grain=grain_set,
            return_all_candidates=return_all_candidates,
        )
        if not possible_joins:
            self._join_cache[cache_key] = None
            return None

        self._join_cache[cache_key] = [
            (join.copy(), frozenset(dims)) for join, dims in possible_joins.items()
        ]
        dbg("possible joins:")
        dbg(possible_joins)
        return possible_joins

    def _table_sets_for_table_list(
        self, tables, field, grain, criteria=None, stop_on_direct=False
    ):
        """Find valid TableSets for a list of tables (typically within one
        priority tier)."""
        direct_tables = []
        join_tables = []
        for field_table in tables:
            if (not grain) or grain.issubset(self._get_table_fields(field_table)):
                direct_tables.append(field_table)
            else:
                join_tables.append(field_table)

        table_sets = []
        for field_table in direct_tables:
            table_set = TableSet(self, field_table, None, grain, set([field]))
            if not self._table_set_meets_criteria_limits(table_set, criteria):
                continue
            table_sets.append(table_set)
            dbg("full grain (%s) covered in %s" % (grain, field_table.fullname))
            if stop_on_direct:
                return table_sets

        for field_table in join_tables:
            joins = self.get_possible_joins(field_table, grain)
            if not joins:
                dbg("table %s can not join at grain %s" % (field_table.fullname, grain))
                continue

            dbg(
                "adding %d possible join(s) to table %s"
                % (len(joins), field_table.fullname)
            )
            matched_for_table = False
            for join in joins:
                table_set = TableSet(self, field_table, join, grain, set([field]))
                if not self._table_set_meets_criteria_limits(table_set, criteria):
                    continue
                table_sets.append(table_set)
                matched_for_table = True

            if not matched_for_table:
                # The shortest join failed criteria_limits on a joined table;
                # fall back to checking alternative join candidates in ascending
                # table-count order.
                alt_joins = self.get_possible_joins(
                    field_table, grain, return_all_candidates=True
                )
                for join in alt_joins or ():
                    table_set = TableSet(self, field_table, join, grain, set([field]))
                    if not self._table_set_meets_criteria_limits(table_set, criteria):
                        continue
                    table_sets.append(table_set)
                    break

        return table_sets

    def find_possible_table_sets(
        self,
        ds_tables_with_field,
        field,
        grain,
        dimension_grain,
        criteria=None,
        stop_at_best_priority=False,
    ):
        """Find table sets that meet the grain

        **Parameters:**

        * **ds_tables_with_field** - (*list of tables*) A list of datasource
        tables that have the target field
        * **field** - (*str*) The target field we are trying to cover
        * **grain** - (*iterable*) The grain the table set must support
        * **dimension_grain** - The subset of the grain that are requested
        dimensions
        * **criteria** - (*list, optional*) The normalized report criteria used
        to filter out candidate table sets that do not satisfy table-level
        `criteria_limits`.
        * **stop_at_best_priority** - (*bool, optional*) If True, evaluate
        tables by ascending priority tier and stop at the first tier with a
        valid TableSet.

        **Returns:**

        (*list*) - A list of TableSets

        """
        eligible_tables = []
        for field_table in ds_tables_with_field:
            if not table_field_allows_grain(field_table, field, dimension_grain):
                continue
            if getattr(field_table.zillion, "criteria_limits", None) and not criteria:
                continue
            eligible_tables.append(field_table)

        if not eligible_tables:
            return []

        if stop_at_best_priority:
            tiers = defaultdict(list)
            for field_table in eligible_tables:
                priority = field_table.zillion.priority
                raiseif(
                    priority is None,
                    f"Expected priority on table {field_table.fullname}",
                )
                tiers[priority].append(field_table)

            for priority in sorted(tiers.keys()):
                tier_sets = self._table_sets_for_table_list(
                    tiers[priority],
                    field,
                    grain,
                    criteria=criteria,
                    stop_on_direct=True,
                )
                if tier_sets:
                    return tier_sets
            return []

        return self._table_sets_for_table_list(
            eligible_tables, field, grain, criteria=criteria, stop_on_direct=False
        )

    def _get_temporal_criteria_field_kind(self, column, field_name):
        """Return the supported temporal conversion type for a field on a column."""
        prefix = getattr(column.zillion, "type_conversion_prefix", None) or ""
        if prefix and field_name.startswith(prefix):
            suffix = field_name[len(prefix) :]
            if suffix in TEMPORAL_CONVERSION_FIELD_NAMES:
                return suffix
        if field_name in TEMPORAL_CONVERSION_FIELD_NAMES:
            return field_name
        return None

    def _build_criteria_summary(self, clauses):
        """Summarize request criteria clauses into exact values and bounds."""
        summary = {"exact_values": None, "lower": None, "upper": None}
        supported = False

        for op, value in clauses:
            if _apply_clause_to_summary(summary, op, value):
                supported = True

        return summary, supported

    def _limit_clause_implied(self, summary, op, value):
        """Return True when summarized criteria imply the given clause."""
        exact_match = None
        if op == ">=":
            exact_match = _all_exact_values_match(summary, lambda x: x >= value)
            if exact_match is not None:
                return exact_match
            return _lower_bound_implies(summary, value, True)

        if op == ">":
            exact_match = _all_exact_values_match(summary, lambda x: x > value)
            if exact_match is not None:
                return exact_match
            return _lower_bound_implies(summary, value, False)

        if op == "<=":
            exact_match = _all_exact_values_match(summary, lambda x: x <= value)
            if exact_match is not None:
                return exact_match
            return _upper_bound_implies(summary, value, True)

        if op == "<":
            exact_match = _all_exact_values_match(summary, lambda x: x < value)
            if exact_match is not None:
                return exact_match
            return _upper_bound_implies(summary, value, False)

        if op == "=":
            exact_match = _all_exact_values_match(summary, lambda x: x == value)
            if exact_match is not None:
                return exact_match
            lower = summary["lower"]
            upper = summary["upper"]
            return bool(
                lower
                and upper
                and lower[0] == value
                and upper[0] == value
                and lower[1]
                and upper[1]
            )

        if op == "!=":
            exact_match = _all_exact_values_match(summary, lambda x: x != value)
            if exact_match is not None:
                return exact_match
            lower = summary["lower"]
            if lower and lower[0] > value:
                return True
            if lower and lower[0] == value and not lower[1]:
                return True
            upper = summary["upper"]
            if upper and upper[0] < value:
                return True
            if upper and upper[0] == value and not upper[1]:
                return True
            return False

        if op == "in":
            exact_match = _all_exact_values_match(summary, lambda x: x in set(value))
            return bool(exact_match)

        if op == "not in":
            exact_match = _all_exact_values_match(
                summary, lambda x: x not in set(value)
            )
            return bool(exact_match)

        if op == "between":
            exact_match = _all_exact_values_match(
                summary, lambda x: value[0] <= x <= value[1]
            )
            if exact_match is not None:
                return exact_match
            return _lower_bound_implies(
                summary, value[0], True
            ) and _upper_bound_implies(summary, value[1], True)

        if op == "not between":
            exact_match = _all_exact_values_match(
                summary, lambda x: x < value[0] or x > value[1]
            )
            if exact_match is not None:
                return exact_match
            upper = summary["upper"]
            if upper and (
                upper[0] < value[0] or (upper[0] == value[0] and not upper[1])
            ):
                return True
            lower = summary["lower"]
            if lower and (
                lower[0] > value[1] or (lower[0] == value[1] and not lower[1])
            ):
                return True
            return False

        if op == "not_in_half_open":
            exact_match = _all_exact_values_match(
                summary, lambda x: x < value[0] or x >= value[1]
            )
            if exact_match is not None:
                return exact_match
            upper = summary["upper"]
            if upper and (
                upper[0] < value[0] or (upper[0] == value[0] and not upper[1])
            ):
                return True
            lower = summary["lower"]
            if lower and lower[0] >= value[1]:
                return True
            return False

        return False

    def _criteria_limit_met(self, tables, limit, criteria):
        """Return True when the request criteria imply a table criteria limit."""
        field_name, op, value = limit
        limit_columns = []
        for table in tables:
            limit_column = self._get_table_field_column_if_present(table, field_name)
            if limit_column is not None:
                limit_columns.append(limit_column)

        candidate_limits = []
        if not limit_columns:
            candidate_limits.append((None, None, [(op, value)]))
        else:
            for limit_column in limit_columns:
                limit_kind = self._get_temporal_criteria_field_kind(
                    limit_column, field_name
                )
                if limit_kind:
                    limit_clauses = _criteria_to_temporal_clauses(limit_kind, op, value)
                else:
                    limit_clauses = [(op, value)]
                if limit_clauses:
                    candidate_limits.append((limit_column, limit_kind, limit_clauses))

        for limit_column, limit_kind, limit_clauses in candidate_limits:
            request_clauses = []
            for req_field, req_op, req_value in criteria or []:
                if limit_column is None:
                    if req_field.name != field_name:
                        continue
                    request_clauses.append((req_op, req_value))
                    continue

                req_column = self._get_table_field_column_if_present(
                    limit_column.table, req_field.name
                )
                if req_column is None:
                    continue

                if req_column is not limit_column:
                    continue

                req_kind = self._get_temporal_criteria_field_kind(
                    req_column, req_field.name
                )
                if limit_kind:
                    if not req_kind:
                        continue
                    clauses = _criteria_to_temporal_clauses(req_kind, req_op, req_value)
                    if not clauses:
                        continue
                    request_clauses.extend(clauses)
                else:
                    request_clauses.append((req_op, req_value))

            if not request_clauses:
                continue

            summary, supported = self._build_criteria_summary(request_clauses)
            if not supported:
                continue

            if all(
                self._limit_clause_implied(summary, clause_op, clause_value)
                for clause_op, clause_value in limit_clauses
            ):
                return True

        return False

    def _table_meets_criteria_limits(self, table, tables, criteria):
        """Return True when a single table is eligible under its criteria limits."""
        limits = getattr(table.zillion, "criteria_limits", None)
        if not limits:
            return True
        if not criteria:
            return False
        return all(
            self._criteria_limit_met(tables, limit, criteria) for limit in limits
        )

    def _get_table_set_tables(self, table_set):
        """Get all tables participating in a candidate table set."""
        tables = [table_set.ds_table]
        if table_set.join:
            for table_name in table_set.join.table_names:
                if table_name == table_set.ds_table.fullname:
                    continue
                tables.append(self.get_table(table_name))
        return tables

    def _table_set_meets_criteria_limits(self, table_set, criteria):
        """Return True when every table in a candidate table set satisfies its limits."""
        tables = self._get_table_set_tables(table_set)
        return all(
            self._table_meets_criteria_limits(table, tables, criteria)
            for table in tables
        )

    def get_dialect_name(self):
        """Get the name of the SQLAlchemy metadata dialect"""
        return self.metadata.bind.dialect.name

    def get_params(self):
        """Get a simple dict representation of the datasource params. This is
        currently not sufficient to completely rebuild the datasource."""
        # TODO: does this need to store entire config?
        return dict(name=self.name)

    def print_info(self):
        """Print the structure of the datasource"""
        print("---- Datasource %s" % self.name)
        print("metrics:")
        self.print_metrics(indent=2)
        print("dimensions:")
        self.print_dimensions(indent=2)

        print()
        for table in self.metadata.tables.values():
            print(format_msg("table: %s" % table.fullname, label=None))
            zillion_info = table.info.get("zillion", None)
            if not zillion_info:
                print(format_msg("table has no zillion info", label=None, indent=2))
                continue

            for column in table.c:
                print(format_msg("column: %s" % column.name, label=None, indent=2))
                zillion_info = column.info.get("zillion", None)
                if not zillion_info:
                    print(
                        format_msg("column has no zillion info", label=None, indent=4)
                    )
                    continue

                print(format_msg(column.info["zillion"], label=None, indent=4))

    def _load_adhoc_tables(self, config):
        """Extract and init the adhoc tables in the DS config. This will return
        a list of processed adhoc tables by name"""
        ds_config_context = get_ds_config_context(self.name)
        adhoc_tables = []

        for table_name, table_config in config.get("tables", {}).items():
            cfg = table_config.copy()
            data_url = cfg.get("data_url", None)
            if not data_url:
                continue

            adhoc_tables.append(table_name)

            # TODO: we currently ignore this with adhoc tables since we
            # don't want to accidentally leak secrets from the DS context.
            # It's allowed for datasource connect urls since those form the
            # entire datasource so it's possible to apply an appropriate
            # context. Here we probably need a way to specify which context
            # is allowed for adhoc tables within each DS context.
            #
            # if get_string_format_args(cfg["data_url"]):
            #     cfg["data_url"] = cfg["data_url"].format(**ds_config_context)

            schema, table_name = get_schema_and_table_name(table_name)
            dt = datatable_from_config(table_name, cfg, schema=schema)
            dt.to_sql(self.metadata.bind)

        return adhoc_tables

    def _apply_table_configs(self, table_configs):
        """Take configs and apply them to the table/column metadata"""

        for table in self.metadata.tables.values():
            if table.fullname not in table_configs:
                continue

            table_config = table_configs[table.fullname]
            table_info = TableInfo.schema_load(table_config, unknown=EXCLUDE)

            zillion_info = table.info.get("zillion", {})
            # Config takes precedence over values on table objects
            zillion_info.update(table_info)
            table.info["zillion"] = TableInfo.create(zillion_info)

            column_configs = table_config.get("columns", None)
            if not column_configs:
                continue

            for column in table.columns:
                if column.name not in column_configs:
                    continue

                column_config = column_configs[column.name]
                zillion_info = column.info.get("zillion", {})
                # Config takes precedence over values on column objects
                zillion_info.update(column_config)

                if table.info["zillion"].use_full_column_names:
                    field_name = default_field_name(column)
                else:
                    field_name = column.name
                is_valid_field_name(field_name)

                zillion_info["fields"] = zillion_info.get("fields", [field_name])
                column.info["zillion"] = ColumnInfo.create(zillion_info)

    def _ensure_metadata_info(self):
        """Ensure that all zillion info are of proper type"""
        for table in self.metadata.tables.values():
            zillion_info = table.info.get("zillion", None)
            if not zillion_info:
                setattr(table, "zillion", None)
                continue

            table.info["zillion"] = TableInfo.create(zillion_info)
            setattr(table, "zillion", table.info["zillion"])

            column_count = 0

            for column in table.c:
                zillion_info = column.info.get("zillion", None) or {}
                if not zillion_info:
                    if not table.zillion.create_fields:
                        raiseif(
                            column.primary_key,
                            (
                                "Primary key column %s must have zillion info defined"
                                % column_fullname(column)
                            ),
                        )
                        # If create_fields IS set the zillion info would
                        # automatically get created on the column and fields
                        # would automatically be created from the columns.
                        # Since it is NOT set, we just set the attribute to
                        # None and move on.
                        setattr(column, "zillion", None)
                        continue

                if table.zillion.use_full_column_names:
                    field_name = default_field_name(column)
                else:
                    field_name = column.name
                is_valid_field_name(field_name)

                zillion_info["fields"] = zillion_info.get("fields", [field_name])
                if column.primary_key:
                    raiseifnot(
                        zillion_info["fields"],
                        (
                            "Primary key column %s must have fields defined and"
                            "one must be a valid dimension"
                        )
                        % column_fullname(column),
                    )
                column.info["zillion"] = ColumnInfo.create(zillion_info)
                setattr(column, "zillion", column.info["zillion"])
                column_count += 1

            raiseifnot(
                column_count,
                "Table %s has no columns with zillion info defined" % table.fullname,
            )

    def _add_conversion_fields(self):
        """Add conversion fields where they are supported"""
        for table in self.metadata.tables.values():
            if not is_active(table):
                continue

            table_fields = get_table_fields(table)
            types_converted = set()

            for column in table.c:
                if not is_active(column):
                    continue

                if not column.zillion.allow_type_conversions:
                    continue

                convs = get_dialect_type_conversions(self.get_dialect_name(), column)
                if convs:
                    raiseif(
                        type(column.type) in types_converted,
                        (
                            "Table %s has multiple columns of same type allowing conversions"
                            % table.fullname
                        ),
                    )
                    types_converted.add(type(column.type))

                for conv in convs:
                    field = conv["field"]

                    if column.zillion.disabled_type_conversions:
                        if field.name in column.zillion.disabled_type_conversions:
                            dbg(
                                f"Skipping conversion field {field.name} for column {column.name}"
                            )
                            continue

                    ds_formula = conv["ds_formula"]
                    ds_criteria_conversions = conv["ds_criteria_conversions"]
                    is_valid_datasource_criteria_conversions(ds_criteria_conversions)
                    field_def = field.copy()
                    field_name = field_def.name

                    if not field_def.description:
                        field_def.description = "Automatic conversion field"

                    if column.zillion.type_conversion_prefix:
                        field_name = column.zillion.type_conversion_prefix + field_name
                        is_valid_field_name(field_name)
                        field_def.name = field_name
                        field_def.display_name = default_field_display_name(field_name)

                    if field_name in table_fields:
                        dbg(
                            "Skipping conversion field %s for column %s, already in table"
                            % (field_name, column_fullname(column))
                        )
                        continue
                    dbg(
                        "Adding conversion field %s for column %s"
                        % (field_name, column_fullname(column))
                    )
                    column.zillion.add_field(
                        dict(
                            name=field_name,
                            ds_formula=ds_formula,
                            ds_criteria_conversions=ds_criteria_conversions,
                        )
                    )

                    if not self.has_field(field_name):
                        if isinstance(field_def, Dimension):
                            self.add_dimension(field_def)
                        else:
                            self.add_metric(field_def)

    def _add_metric_column(self, column, field, aggregation=None, rounding=None):
        """Add a metric to the datasource from a column"""
        if not self.has_metric(field):
            dbg(
                "Adding metric %s from column %s.%s"
                % (field, self.name, column_fullname(column))
            )
            _aggregation, _rounding = infer_aggregation_and_rounding(column)
            aggregation = (
                aggregation.lower() if aggregation is not None else _aggregation
            )
            rounding = int(rounding) if rounding is not None else _rounding
            metric = Metric(
                field, column.type, aggregation=aggregation, rounding=rounding
            )
            self.add_metric(metric)

    def _add_dimension_column(self, column, field):
        """Add a dimension to the datasource from a column"""
        if not self.has_dimension(field):
            dbg(
                "Adding dimension %s from column %s.%s"
                % (field, self.name, column_fullname(column))
            )
            dimension = Dimension(field, column.type)
            self.add_dimension(dimension)

    def _add_metric_table_fields(self, table):
        """Populate fields from a metric table"""

        for column in table.c:
            if not is_active(column):
                continue

            for field, field_def in column.zillion.get_fields().items():
                if self.has_field(field):
                    continue

                if not table.zillion.create_fields:
                    # If create_fields is False we do not automatically create fields
                    # from columns. The field would have to be explicitly defined
                    # in the metrics/dimensions of the datasource.
                    continue

                formula = (
                    field_def.get("ds_formula", None)
                    if isinstance(field_def, dict)
                    else None
                )
                if is_probably_metric(column, formula=formula):
                    self._add_metric_column(
                        column,
                        field,
                    )
                else:
                    self._add_dimension_column(column, field)

    def _add_dimension_table_fields(self, table):
        """Populate fields from a dimension table"""
        for column in table.c:
            if not is_active(column):
                continue

            for field in column.zillion.get_field_names():
                if self.has_metric(field):
                    raise ZillionException(
                        "Dimension table has metric field: %s" % field
                    )

                if self.has_dimension(field):
                    continue

                if not table.zillion.create_fields:
                    # If create_fields is False we do not automatically create fields
                    # from columns. The field would have to be explicitly defined
                    # in the metrics/dimensions of the datasource.
                    continue

                self._add_dimension_column(column, field)

    def _populate_fields(self, config):
        """Populate fields from a datasource config"""
        self._populate_global_fields(config, force=True)

        for table in self.metadata.tables.values():
            if not is_active(table):
                continue
            if table.zillion.type == TableTypes.METRIC:
                self._add_metric_table_fields(table)
            elif table.zillion.type == TableTypes.DIMENSION:
                self._add_dimension_table_fields(table)
            else:
                raise ZillionException("Invalid table type: %s" % table.zillion.type)

    def _rebuild_field_indexes(self):
        """Pre-index table/column/field mappings and per-table reachable fields."""
        table_fields = {}
        table_field_columns = {}
        field_to_columns = defaultdict(list)
        field_to_tables = defaultdict(list)

        for table in self.metadata.tables.values():
            if not is_active(table):
                continue
            col_map = {}
            for col in table.c:
                if not is_active(col):
                    continue
                for field_name in col.zillion.get_field_names():
                    if field_name not in col_map:
                        col_map[field_name] = col
                    field_to_columns[field_name].append(col)
            table_fields[table.fullname] = frozenset(col_map.keys())
            table_field_columns[table.fullname] = col_map
            for field_name in col_map:
                field_to_tables[field_name].append(table)

        self._table_fields = table_fields
        self._table_field_columns = table_field_columns
        self._field_to_columns = dict(field_to_columns)
        self._field_to_tables = dict(field_to_tables)

        reachable_fields = {}
        for table in self.metadata.tables.values():
            if not is_active(table):
                continue
            start = table.fullname
            visited = {start}
            fields = set(table_fields.get(start, ()))
            queue = deque()
            for nbr in self._get_valid_first_hops(table):
                if nbr not in visited:
                    visited.add(nbr)
                    fields |= table_fields.get(nbr, frozenset())
                    queue.append(nbr)
            while queue:
                curr = queue.popleft()
                for nbr in self._graph.successors(curr):
                    if nbr not in visited:
                        visited.add(nbr)
                        fields |= table_fields.get(nbr, frozenset())
                        queue.append(nbr)
            reachable_fields[start] = frozenset(fields)

        self._reachable_fields = reachable_fields
        self._join_cache = {}

    def _build_graph(self):
        """Build a directional graph representing the relationships between
        tables in the datasource"""

        graph = nx.DiGraph()
        self._graph = graph
        for table in self.metadata.tables.values():
            if not is_active(table):
                continue

            self._graph.add_node(table.fullname)
            neighbors = self.find_neighbor_tables(table)
            for neighbor in neighbors:
                self._graph.add_node(neighbor.table.fullname)
                self._graph.add_edge(
                    table.fullname,
                    neighbor.table.fullname,
                    join_fields=neighbor.join_fields,
                )

        self._rebuild_field_indexes()

    def _invert_field_joins(self, field_joins):
        """Take a map of fields to relevant joins and invert it"""
        join_fields = defaultdict(set)
        for field, joins in field_joins.items():
            for join in joins:
                if join in join_fields:
                    dbg("join %s already used, adding field %s" % (join, field))
                join_fields[join].add(field)
        return join_fields

    def _populate_max_join_field_coverage(self, join_fields, grain):
        """Populate the relevant grain fields a join can cover"""
        grain_set = set(grain)
        for join, covered_fields in join_fields.items():
            if len(covered_fields) == len(grain_set):
                continue
            all_covered_fields = join.get_covered_fields()
            covered_fields |= grain_set & all_covered_fields

    def _eliminate_redundant_joins(self, sorted_join_fields, main_table):
        """Eliminate joins that aren't providing unique fields or are just table
        supersets of other joins"""
        joins_to_delete = set()
        main_pk = main_table.zillion.primary_key
        join_meta = [
            (
                join,
                covered_fields,
                set(join.table_names),
                len(join) > 1
                and self.get_table(join.table_names[1]).zillion.primary_key == main_pk,
            )
            for join, covered_fields in sorted_join_fields
        ]

        for join, covered_fields, join_tables, join_has_main_pk in join_meta:
            if join in joins_to_delete:
                continue

            dbg(
                "Finding redundant joins for %s / %s"
                % (join.table_names, covered_fields)
            )
            for (
                other_join,
                other_covered_fields,
                other_tables,
                other_has_main_pk,
            ) in join_meta:
                if join == other_join or other_join in joins_to_delete:
                    continue

                if join_tables.issubset(other_tables) and not (
                    other_covered_fields - covered_fields
                ):
                    dbg(
                        "Removing redundant join %s / %s"
                        % (other_join.table_names, other_covered_fields),
                        indent=4,
                    )
                    joins_to_delete.add(other_join)
                    continue

                # If this join goes through a table that contains the PK of the
                # main table, remove joins that cover the same grain but don't
                # have that PK. This is assumed to lead to more efficient joins
                # and match the intent of the schema.
                if (
                    join_has_main_pk
                    and not other_has_main_pk
                    and other_covered_fields == covered_fields
                    and len(other_join) > 1
                ):
                    dbg(
                        "Removing redundant join %s / %s"
                        % (other_join.table_names, other_covered_fields),
                        indent=4,
                    )
                    joins_to_delete.add(other_join)

        dbg(f"Removing {len(joins_to_delete)} redundant joins")
        sorted_join_fields = [
            (join, fields)
            for join, fields in sorted_join_fields
            if join not in joins_to_delete
        ]
        return sorted_join_fields

    def _find_join_combinations(
        self, sorted_join_fields, grain, return_all_candidates=False
    ):
        """Find candidate join combinations that cover the entire grain using
        bitmask fixed-point reduction and branch-and-bound set cover."""
        grain_list = list(grain)
        if not grain_list:
            return []

        dim_bits = {dim: 1 << i for i, dim in enumerate(grain_list)}
        full_dim_mask = (1 << len(grain_list)) - 1

        table_bits = {}
        table_priorities = {}
        dim_masks = []
        tbl_masks = []
        fact_dim_masks = []
        for join, covered_fields in sorted_join_fields:
            d_mask = 0
            for dim in covered_fields:
                bit = dim_bits.get(dim)
                if bit:
                    d_mask |= bit
            t_mask = 0
            for tname in join.table_names:
                t_bit = table_bits.get(tname)
                if t_bit is None:
                    t_bit = 1 << len(table_bits)
                    table_bits[tname] = t_bit
                    table_priorities[t_bit] = self._get_table_priority(tname)
                t_mask |= t_bit
            fd_mask = 0
            for tname in self._get_join_fact_dim_tables(join):
                fd_mask |= table_bits[tname]
            dim_masks.append(d_mask)
            tbl_masks.append(t_mask)
            fact_dim_masks.append(fd_mask)

        # Shift priorities by min_priority so every table weight is >= 0.
        # For any fixed table count, sum(p - min_p) preserves exact ordering of
        # sum(p) while keeping partial priority sums monotonically non-decreasing
        # for branch-and-bound pruning.
        min_priority = min(table_priorities.values()) if table_priorities else 0
        bit_shifted_prio = {
            bit: prio - min_priority for bit, prio in table_priorities.items()
        }

        def mask_priority(t_mask):
            total = 0
            m = t_mask
            while m:
                bit = m & -m
                total += bit_shifted_prio[bit]
                m ^= bit
            return total

        max_joins = zillion_config.get("DATASOURCE_MAX_JOINS", None)
        max_candidates = zillion_config.get("DATASOURCE_MAX_JOIN_CANDIDATES", None)

        required_indices = []
        covered_mask = 0
        active = list(range(len(sorted_join_fields)))

        # Fixed-point reduction: peel off uniquely required joins and drop
        # dominated/redundant options before branching.
        changed = True
        while changed and covered_mask != full_dim_mask:
            changed = False
            uncovered_mask = full_dim_mask & ~covered_mask
            active = [idx for idx in active if dim_masks[idx] & uncovered_mask]

            # Drop dominated joins when only seeking the optimal solution
            if not return_all_candidates and len(active) > 1:
                dominated = set()
                for pos, idx in enumerate(active):
                    if idx in dominated:
                        continue
                    rem_i = dim_masks[idx] & uncovered_mask
                    t_i = tbl_masks[idx]
                    fd_i = fact_dim_masks[idx]
                    for other_pos, other in enumerate(active):
                        if idx == other or other in dominated:
                            continue
                        rem_o = dim_masks[other] & uncovered_mask
                        t_o = tbl_masks[other]
                        fd_o = fact_dim_masks[other]
                        if (
                            (t_i & t_o) == t_i
                            and (rem_o & ~rem_i) == 0
                            and (fd_i & fd_o) == fd_i
                        ):
                            if t_i != t_o or rem_i != rem_o or fd_i != fd_o or pos < other_pos:
                                dominated.add(other)
                if dominated:
                    active = [idx for idx in active if idx not in dominated]
                    changed = True

            # Check each uncovered dimension for unique coverage
            rem = uncovered_mask
            while rem:
                bit = rem & -rem
                rem ^= bit
                covering = [idx for idx in active if dim_masks[idx] & bit]
                if not covering:
                    return []
                if len(covering) == 1:
                    req_idx = covering[0]
                    required_indices.append(req_idx)
                    covered_mask |= dim_masks[req_idx]
                    active.remove(req_idx)
                    changed = True
                    break

        # Drop any required join whose tables are a subset of another required join
        if len(required_indices) > 1:
            filtered_required = []
            for pos, idx in enumerate(required_indices):
                t_i = tbl_masks[idx]
                is_sub = any(
                    other_pos != pos and (t_i & tbl_masks[other]) == t_i
                    for other_pos, other in enumerate(required_indices)
                )
                if not is_sub:
                    filtered_required.append(idx)
            required_indices = filtered_required

        req_tbl_mask = 0
        req_fact_dim_mask = 0
        for idx in required_indices:
            req_tbl_mask |= tbl_masks[idx]
            req_fact_dim_mask |= fact_dim_masks[idx]
        req_prio = mask_priority(req_tbl_mask)

        dbg(f"{len(sorted_join_fields)} total joins, {len(required_indices)} required")

        if covered_mask == full_dim_mask:
            return [[sorted_join_fields[idx] for idx in required_indices]]

        uncovered_bits = []
        rem = full_dim_mask & ~covered_mask
        while rem:
            bit = rem & -rem
            rem ^= bit
            uncovered_bits.append(bit)

        dim_to_active = {
            bit: [idx for idx in active if dim_masks[idx] & bit]
            for bit in uncovered_bits
        }

        best_score = (float("inf"), float("inf"), float("inf"), float("inf"))
        best_combo = None
        all_combos = []
        seen_combo_keys = set()

        def search(chosen, cur_dim_mask, cur_tbl_mask, cur_prio, cur_fd_mask, depth):
            nonlocal best_score, best_combo

            if cur_dim_mask == full_dim_mask:
                score = (
                    cur_tbl_mask.bit_count(),
                    cur_prio,
                    cur_fd_mask.bit_count(),
                    len(chosen),
                )
                if not return_all_candidates:
                    if score < best_score:
                        best_score = score
                        best_combo = list(chosen)
                else:
                    combo_key = frozenset(chosen)
                    if combo_key not in seen_combo_keys:
                        seen_combo_keys.add(combo_key)
                        all_combos.append((score, list(chosen)))
                return

            if max_joins is not None and depth >= max_joins:
                return

            if return_all_candidates and max_candidates and len(all_combos) >= max_candidates:
                return

            cur_t = cur_tbl_mask.bit_count()
            if not return_all_candidates:
                if cur_t > best_score[0]:
                    return
                if (
                    cur_t == best_score[0]
                    and (cur_t, cur_prio, cur_fd_mask.bit_count(), len(chosen) + 1)
                    >= best_score
                ):
                    return

            # Minimum Remaining Values (MRV): pick uncovered dimension with fewest options
            rem_mask = full_dim_mask & ~cur_dim_mask
            best_bit = None
            best_options = None
            while rem_mask:
                bit = rem_mask & -rem_mask
                rem_mask ^= bit
                opts = dim_to_active[bit]
                if best_options is None or len(opts) < len(best_options):
                    best_bit = bit
                    best_options = opts
                    if len(opts) <= 1:
                        break

            def opt_sort_key(idx):
                added_tbls = tbl_masks[idx] & ~cur_tbl_mask
                added_t = added_tbls.bit_count()
                newly_covered = (dim_masks[idx] & ~cur_dim_mask).bit_count()
                added_fd = (fact_dim_masks[idx] & ~cur_fd_mask).bit_count()
                if newly_covered:
                    return (
                        added_t / newly_covered,
                        mask_priority(added_tbls) / newly_covered,
                        added_fd / newly_covered,
                        -newly_covered,
                        added_t,
                    )
                return (float("inf"), float("inf"), float("inf"), 0, added_t)

            ordered_opts = sorted(best_options, key=opt_sort_key)

            for idx in ordered_opts:
                t_idx = tbl_masks[idx]
                next_tbl_mask = cur_tbl_mask | t_idx
                next_t = next_tbl_mask.bit_count()
                if not return_all_candidates and next_t > best_score[0]:
                    continue
                next_prio = cur_prio + mask_priority(t_idx & ~cur_tbl_mask)
                next_fd_mask = cur_fd_mask | fact_dim_masks[idx]
                if (
                    not return_all_candidates
                    and (next_t, next_prio, next_fd_mask.bit_count(), len(chosen) + 1)
                    >= best_score
                ):
                    continue
                if any(
                    (tbl_masks[c] & t_idx) == tbl_masks[c]
                    or (t_idx & tbl_masks[c]) == t_idx
                    for c in chosen
                ):
                    continue
                chosen.append(idx)
                search(
                    chosen,
                    cur_dim_mask | dim_masks[idx],
                    next_tbl_mask,
                    next_prio,
                    next_fd_mask,
                    depth + 1,
                )
                chosen.pop()
                if (
                    return_all_candidates
                    and max_candidates
                    and len(all_combos) >= max_candidates
                ):
                    return

        search(
            list(required_indices),
            covered_mask,
            req_tbl_mask,
            req_prio,
            req_fact_dim_mask,
            0,
        )

        if not return_all_candidates:
            if best_combo is None:
                return []
            return [[sorted_join_fields[idx] for idx in best_combo]]

        all_combos.sort(key=lambda item: item[0])
        return [
            [sorted_join_fields[idx] for idx in combo] for _, combo in all_combos
        ]

    def _combine_orthogonal_joins(self, candidates):
        """Combine any joins that orthogonally stem from a common table.

        NOTE: this needs more thorough review, and there may be a better way
        to handle this or combine joins at a different step in the process.
        """

        result = []
        for join_combo in candidates:
            root_joins = {}

            for join, covered_fields in join_combo:
                root_table = join.table_names[0]
                if root_table not in root_joins:
                    root_joins[root_table] = (join, covered_fields)
                else:
                    existing_join, existing_fields = root_joins[root_table]
                    dbg(
                        f"Combining join {join.table_names} into {existing_join.table_names}"
                    )
                    new_join = Join.combine(existing_join, join)
                    new_fields = existing_fields | covered_fields
                    root_joins[root_table] = (new_join, new_fields)

            final_combo = tuple([x for x in root_joins.values()])
            for row in final_combo:
                dbg(f"Final combo join: {row[0].table_names}")
            result.append(final_combo)

        return result

    def _choose_best_join_combination(self, candidates, full_grain=None):
        """Choose the best join combination from the candidates by fewest
        tables, then lowest table priority sum, fewest metric->dimension
        attachments, and fewest separate branches."""
        ordered = sorted(candidates, key=self._join_combo_rank_key)
        chosen = ordered[0]
        join_fields = {}
        for join, covered_fields in chosen:
            final_fields = set(full_grain) if full_grain is not None else set(covered_fields)
            join_fields[join] = final_fields
            dbg(f"join {join.table_names} covers {final_fields}")
            join.add_fields(final_fields)
        return join_fields

    def _consolidate_field_joins(
        self,
        table,
        grain,
        field_joins,
        full_grain=None,
        return_all_candidates=False,
    ):
        """This takes a mapping of fields to joins that satisfy each field and
        returns a minimized map of joins to fields satisfied by that join."""
        target_fields = set(full_grain) if full_grain is not None else set(grain)

        # Some preliminary shuffling of the inputs to support later logic
        join_fields = self._invert_field_joins(field_joins)
        self._populate_max_join_field_coverage(join_fields, grain)

        main_pk = table.zillion.primary_key

        def single_join_sort_key(kv):
            join, covered = kv
            has_main_pk = (
                len(join) > 1
                and bool(main_pk)
                and self.get_table(join.table_names[1], check_active=False).zillion.primary_key
                == main_pk
            )
            return (
                -len(covered),
                len(join),
                0 if has_main_pk else 1,
                sum(self._get_table_priority(t) for t in join.table_names),
                len(self._get_join_fact_dim_tables(join)),
            )

        sorted_join_fields = sorted(join_fields.items(), key=single_join_sort_key)

        if (
            not return_all_candidates
            and len(sorted_join_fields[0][1]) == len(grain)
            and len(sorted_join_fields[0][0]) <= 2
        ):
            # A 1- or 2-table single join covering the full grain cannot be tied
            # by any multi-join combination.
            join = sorted_join_fields[0][0]
            join.add_fields(target_fields)
            return {join: target_fields}

        if return_all_candidates:
            single_full = [
                [(join, covered)]
                for join, covered in sorted_join_fields
                if len(covered) == len(grain)
            ]
            remaining = [
                (join, covered)
                for join, covered in sorted_join_fields
                if len(covered) < len(grain)
            ]
            combos = list(single_full)
            if remaining:
                combos.extend(
                    self._find_join_combinations(
                        remaining, grain, return_all_candidates=True
                    )
                )
            if not combos:
                return {}
            combos.sort(key=self._join_combo_rank_key)
            combined = self._combine_orthogonal_joins(combos)
            result = {}
            for combo in combined:
                for join, _ in combo:
                    if join not in result:
                        join.add_fields(target_fields)
                        result[join] = set(target_fields)
            return result

        sorted_join_fields = self._eliminate_redundant_joins(sorted_join_fields, table)
        candidates = self._find_join_combinations(sorted_join_fields, grain)
        if not candidates:
            return {}
        candidates = self._combine_orthogonal_joins(candidates)
        join_fields = self._choose_best_join_combination(
            candidates, full_grain=target_fields
        )
        return join_fields

    def _find_joins_to_dimension(
        self, table, dimension, active_nodes=None, valid_first_hops=None
    ):
        """Find pruned simple join paths from `table` to `dimension`. Stops
        expanding any branch as soon as a table providing `dimension` is
        reached, and enforces `incomplete_dimensions` on step 0."""
        joins = []

        dim_columns = self.get_columns_with_field(dimension)
        dim_column_table_map = {c.table.fullname: c for c in dim_columns}
        if not dim_column_table_map:
            return joins

        start = table.fullname
        if start in dim_column_table_map:
            joins.append(
                join_from_path(
                    self, [start], field_map={dimension: dim_column_table_map[start]}
                )
            )
            return joins

        if valid_first_hops is None:
            valid_first_hops = self._get_valid_first_hops(table)

        first_hops = [
            nbr
            for nbr in valid_first_hops
            if active_nodes is None or nbr in active_nodes
        ]
        if not first_hops:
            return joins

        path = [start]
        visited = {start}

        def dfs(curr):
            if curr in dim_column_table_map:
                joins.append(
                    join_from_path(
                        self,
                        list(path),
                        field_map={dimension: dim_column_table_map[curr]},
                    )
                )
                return

            for nbr in self._graph.successors(curr):
                if nbr in visited:
                    continue
                if active_nodes is not None and nbr not in active_nodes:
                    continue
                visited.add(nbr)
                path.append(nbr)
                dfs(nbr)
                path.pop()
                visited.remove(nbr)

        for nbr in first_hops:
            visited.add(nbr)
            path.append(nbr)
            dfs(nbr)
            path.pop()
            visited.remove(nbr)

        dbg("Found joins to dim %s for table %s:" % (dimension, table.fullname))
        dbg(joins)
        return joins

    @classmethod
    def from_db_file(
        cls,
        file,
        name=None,
        config=None,
        if_exists=IfFileExistsModes.FAIL,
        replace_after=DEFAULT_REPLACE_AFTER,
    ):
        """Create a DataSource from a sqlite db file path or url

        **Parameters:**

        * **file** - (*str*) A file path/url pointing to a SQLite database
        * **name** - (*str, optional*) The name to give the datasource. If blank it
        will be derived from the file name.
        * **config** - (*dict, optional*) A DataSourceConfigSchema dict config.
        Note that the connect param of this config will be overwritten if
        present!
        * **if_exists** - (*str, optional*) Control behavior when the database
        already exists
        * **replace_after** - (*str, optional*) Replace the data file after this
        interval if `if_exists` is "replace_after". See `url_connect` docs for
        more information.

        **Returns:**

        (*DataSource*) - A DataSource created from the db and config

        """
        config = (config or {}).copy()
        connect = config.get("connect", {})
        if connect:
            connect = {}
            warn("Overwriting datasource connect settings for from_db_file()")
        connect["func"] = "zillion.datasource.url_connect"

        if os.path.isfile(file):
            url = "sqlite:///" + os.path.abspath(file)
            connect["params"] = dict(connect_url=url, if_exists=if_exists)
        else:
            connect["params"] = dict(data_url=file, if_exists=if_exists)
            if replace_after:
                connect["params"]["replace_after"] = replace_after

        config["connect"] = connect

        name = name or entity_name_from_file(file)
        return cls(name, config=config)

    @classmethod
    def from_datatables(cls, name, datatables, config=None):
        """Create a DataSource from a list of datatables

        **Parameters:**

        * **name** - (*str*) The name to give the datasource
        * **datatables** - (*list of AdHocDataTables*) A list of AdHocDataTables
        to use to create the DataSource
        * **config** - (*dict, optional*) A DataSourceConfigSchema dict config

        **Returns:**

        (*DataSource*) - A DataSource created from the datatables and config

        """
        config = dict(config) if config else {}
        config["tables"] = dict(config.get("tables", {}))
        ds_name = cls._check_or_create_name(name)

        if config.get("connect", None):
            metadata = metadata_from_connect(config["connect"], name)
            engine = metadata.bind
            del config["connect"]  # will pass metadata directly
        else:
            # No connection URL specified, let's create an adhoc SQLite DB
            conn_url = get_adhoc_datasource_url(ds_name)
            engine = sa.create_engine(
                conn_url,
                echo=False,
                pool_pre_ping=True,
                **get_engine_extra_kwargs(conn_url),
            )
            metadata = sa.MetaData()
            metadata.bind = engine

        for dt in datatables:
            dt.to_sql(engine)
            config.setdefault("tables", {})[dt.fullname] = dt.table_config

        reflect_metadata(metadata)
        return cls(ds_name, metadata=metadata, config=config)

    @classmethod
    def from_data_file(
        cls,
        file,
        primary_key,
        ds_name=None,
        schema="main",
        table_name=None,
        # TODO infer table type from columns if not provided
        table_type="metric",
        **kwargs,
    ):
        """Create a DataSource from a data file path/url that represents a single table

        **Parameters:**

        * **file** - (*str*) A file path/url pointing to a data file. If remote the
        file will be downloaded to the adhoc data directory.
        * **primary_key** - (*list of str*)  A list of fields representing the
        primary key of the table
        * **ds_name** - (*str, optional*) The name to give the datasource
        * **schema** - (*str, optional*) The schema to create the table in
        * **table_name** - (*str, optional*) The name to give the table. If blank it will be
        derived from the file name.
        * **table_type** - (*str, optional*) Specifies the TableType
        * **kwargs** - (*dict, optional*) Additional keyword arguments to pass to
        the the AdHocDataTable

        **Returns:**

        (*DataSource*) - A DataSource created from the file data and config

        """
        raiseifnot(schema, "Schema must be specified")
        table_name = table_name or table_safe_name(entity_name_from_file(file))
        table_config = dict(
            data_url=file,
            type=table_type,
            primary_key=primary_key,
            **kwargs,
        )
        dt = datatable_from_config(table_name, table_config, schema=schema)
        return cls.from_datatables(ds_name, [dt])

    @classmethod
    def _check_or_create_name(cls, name):
        """Validate the datasource name or create one if necessary"""
        if not name:
            datestr = datetime.datetime.utcnow().strftime("%Y%m%d%H%M%S")
            name = "zillion_ds_%s_%s" % (datestr, random.randint(0, int(1e9)))
            return name
        raiseifnot(
            set(name) <= DATASOURCE_NAME_ALLOWED_CHARS,
            (
                'DataSource name "%s" has invalid characters. Allowed: %s'
                % (name, DATASOURCE_NAME_ALLOWED_CHARS_STR)
            ),
        )
        return name


class AdHocDataTable(PrintMixin):
    """Create an adhoc table from raw data that can be added to a DataSource

    **Parameters:**

    * **name** - (*str*) The name of the table
    * **data** - (*iterable, DataFrame, or str*) The data to create the adhoc
    table from
    * **table_type** - (*str*) Specify the TableType
    * **columns** - (*dict, optional*) Column configuration for the table
    * **primary_key** - (*list of str, optional*) A list of fields that make
    up the primary key of the table
    * **parent** - (*str, optional*) A reference to a parent table in the
    same datasource
    * **if_exists** - (*str, optional*) Control behavior when datatables
    already exist in the database
    * **drop_dupes** - (*bool, optional*) Drop duplicate primary key rows when
    loading the table
    * **convert_types** - (*dict, optional*) A mapping of column names to types
    to convert to when loading the table. The types must be strings representing
    valid sqlalchemy types. Ex: {"col1": "date", "col2": "integer"}
    * **fillna_value** - (*str or int, optional*) Fill null values in primary
    key columns with this value before writing to a SQL database.
    * **schema** - (*str, optional*) The schema in which the table resides
    * **kwargs** - Keyword arguments passed to
    pandas.DataFrame.from_records if a DataFrame is created from iterable
    data

    """

    repr_attrs = ["name", "primary_key", "table_config"]

    @initializer
    def __init__(
        self,
        name,
        data,
        table_type,
        columns=None,
        primary_key=None,
        parent=None,
        if_exists=IfExistsModes.FAIL,
        drop_dupes=False,
        convert_types=None,
        fillna_value="",
        use_full_column_names=False,
        schema=None,
        **kwargs,
    ):
        """Initializes the datatable by parsing its config, but does not
        actually add it to a particular DB yet. It is assumed the DataSource
        will do that later.
        """
        self.df_kwargs = kwargs or {}
        self.fillna_value = fillna_value or ""

        self.primary_key_columns = None
        if primary_key:
            if not columns:
                # Assume specified primary key fields match column names
                self.primary_key_columns = self.primary_key
            else:
                pk_columns = []
                for pk in self.primary_key:
                    found = False
                    for column_name, column_config in columns.items():
                        if pk in column_config.get("fields", []):
                            pk_columns.append(column_name)
                            found = True
                            break
                    if not found:
                        pk_columns.append(pk)
                self.primary_key_columns = pk_columns

        self.table_config = TableConfigSchema().load(
            dict(
                type=table_type,
                columns=self.columns,
                create_fields=True,
                parent=parent,
                if_exists=if_exists,
                drop_dupes=drop_dupes,
                convert_types=convert_types,
                primary_key=primary_key or [],
                use_full_column_names=use_full_column_names,
            )
        )

    @property
    def fullname(self):
        """Table full name"""
        if self.schema:
            return "%s.%s" % (self.schema, self.name)
        return self.name

    def get_dataframe(self):
        """Get the DataFrame representation of the data"""
        if isinstance(self.data, pd.DataFrame):
            return self.data

        kwargs = self.df_kwargs.copy()
        if self.columns:
            kwargs["columns"] = self.columns
        return pd.DataFrame.from_records(
            self.data, index=self.primary_key_columns, **kwargs
        )

    def table_exists(self, engine):
        """Determine if this table exists"""
        return _engine_has_table(engine, self.name, schema=self.schema)

    def to_sql(self, engine, method="multi", chunksize=int(1e3)):
        """Push the adhoc table data to a SQL database.

        **Parameters:**

        * **engine** - (*SQLAlchemy connection engine*) The engine used to
        connect to the database
        * **method** - (*str, optional*) Kept for API compatibility
        * **chunksize** - (*int, optional*) Number of rows per executemany batch

        """
        if_exists = self.if_exists
        if _engine_has_table(engine, self.name, schema=self.schema):
            if if_exists == IfExistsModes.FAIL:
                raise ValueError(f"Table {self.fullname} already exists.")
            if if_exists == IfExistsModes.IGNORE:
                return
            if if_exists == IfExistsModes.REPLACE:
                meta = sa.MetaData(bind=engine)
                table = sa.Table(self.name, meta, schema=self.schema)
                table.drop(engine, checkfirst=True)

        df = self.get_dataframe()

        if self.primary_key_columns:
            if isinstance(df.index, pd.MultiIndex):
                df.index = pd.MultiIndex.from_frame(
                    df.index.to_frame().fillna(self.fillna_value)
                )
            else:
                df.index = df.index.fillna(self.fillna_value)

        if (not df.empty) and self.drop_dupes:
            orig_len = len(df)
            dedupe_subset = self.primary_key_columns or None
            df = df[~df.reset_index().duplicated(subset=dedupe_subset).values]
            if len(df) != orig_len:
                warn(
                    "DataFrame size dropped from %s to %s due to duplicates"
                    % (orig_len, len(df))
                )

        has_named_index = any(name is not None for name in df.index.names)

        columns = []
        # Handle columns from DataFrame
        for c in df.columns:
            col_type = (
                self.convert_types.get(c)
                if self.convert_types and c in self.convert_types
                else str(df.dtypes[c])
            )
            columns.append(sa.Column(c, type_string_to_sa_type(col_type)))
        # Handle index columns
        index_col_names = []
        if has_named_index:
            for name, series in df.index.to_frame().items():
                if name is None:
                    continue
                index_col_names.append(name)
                col_type = (
                    self.convert_types.get(name)
                    if self.convert_types and name in self.convert_types
                    else str(series.dtype)
                )
                columns.append(sa.Column(name, type_string_to_sa_type(col_type)))

        meta = sa.MetaData(bind=engine)
        table_args = list(columns)
        if index_col_names:
            table_args.append(
                sa.PrimaryKeyConstraint(*index_col_names, name=f"pk_{self.name}")
            )
        table = sa.Table(
            self.name,
            meta,
            *table_args,
            schema=self.schema,
        )

        meta.create_all(engine, tables=[table], checkfirst=True)

        # Insert the data into the table
        with engine.connect() as connection:
            raw_connection = connection.connection
            cursor = raw_connection.cursor()

            # Use backticks for MySQL, double quotes for SQLite
            dialect_name = engine.dialect.name
            if dialect_name == "mysql":
                col_quote = lambda x: f"`{x}`"  # noqa: E731
            else:
                col_quote = lambda x: f'"{x}"'  # noqa: E731

            if has_named_index:
                insert_df = df.reset_index()
                insert_col_names = list(index_col_names) + list(df.columns)
                insert_df = insert_df[insert_col_names]
            else:
                insert_df = df
                insert_col_names = list(df.columns)

            if not insert_col_names:
                raise ValueError("No columns found for SQL insert.")

            cols = ",".join(col_quote(c) for c in insert_col_names)

            # Determine placeholder style based on dialect
            if dialect_name == "sqlite":
                placeholder = "?"
            else:
                placeholder = "%s"
            placeholders = ",".join([placeholder] * len(insert_col_names))

            sql = f"INSERT INTO {self.fullname} ({cols}) VALUES ({placeholders})"

            batch_size = chunksize if chunksize and chunksize > 0 else len(insert_df) or 1
            batch = []
            for row in insert_df.itertuples(index=False, name=None):
                batch.append(tuple(row))
                if len(batch) >= batch_size:
                    cursor.executemany(sql, batch)
                    batch = []
            if batch:
                cursor.executemany(sql, batch)
            raw_connection.commit()


class SQLiteDataTable(AdHocDataTable):
    """AdHocDataTable from an existing sqlite database on the local filesystem

    Note: the "data" param to AdHocDataTable is ignored. This is simply a
    workaround to get an AdHocDataTable reference for an existing SQLite DB
    without having to recreate anything from data.

    """

    def get_dataframe(self):
        raise NotImplementedError

    def to_sql(self, engine, **kwargs):
        raiseifnot(self.table_exists(engine), "SQLiteDataTable table does not exist")


class CSVDataTable(AdHocDataTable):
    """AdHocDataTable from a JSON file using pandas.read_csv"""

    def get_dataframe(self):
        info("Reading CSV from %s" % self.data)
        return pd.read_csv(
            self.data,
            index_col=self.primary_key_columns,
            usecols=list(self.columns.keys()) if self.columns else None,
            **self.df_kwargs,
        )


class ExcelDataTable(AdHocDataTable):
    """AdHocDataTable from a JSON file using pandas.read_excel"""

    def get_dataframe(self):
        info("Reading Excel File from %s" % self.data)
        df = pd.read_excel(
            self.data,
            usecols=list(self.columns.keys()) if self.columns else None,
            **self.df_kwargs,
        )
        if self.primary_key_columns and df.index.names != self.primary_key_columns:
            df = df.set_index(self.primary_key_columns)
        return df


class JSONDataTable(AdHocDataTable):
    """AdHocDataTable from a JSON file using pandas.read_json"""

    def get_dataframe(self, orient="table"):
        info("Reading JSON from %s" % self.data)
        df = pd.read_json(self.data, orient=orient, **self.df_kwargs)
        if self.primary_key_columns and df.index.names != self.primary_key_columns:
            df = df.set_index(self.primary_key_columns)
        return df


class HTMLDataTable(AdHocDataTable):
    """AdHocDataTable from an html table using pandas.read_html. By default it
    expects a table in the same format as produced by:
    `df.reset_index().to_html("table.html", index=False)`"""

    def get_dataframe(self):
        info("Reading HTML from %s" % self.data)
        dfs = pd.read_html(self.data, **self.df_kwargs)
        raiseifnot(dfs, "No html table found")
        raiseifnot(len(dfs) == 1, "More than one html table found")
        df = dfs[0]
        if self.primary_key_columns and df.index.names != self.primary_key_columns:
            df = df.set_index(self.primary_key_columns)
        return df


class GoogleSheetsDataTable(AdHocDataTable):
    """AdHocDataTable from a google sheet. Parsed as a CSVDataTable."""

    def get_dataframe(self):
        url = self.data
        parsed = urlparse(url)
        params = parse_qs(parsed.query)
        if params.get("format", None) == ["csv"]:
            pass
        elif parsed.path.endswith("/edit"):
            parsed = parsed._replace(
                path=parsed.path.replace("/edit", "/export"), query="format=csv"
            )
            url = urlunparse(parsed)
        else:
            raise ZillionException("Unsupported google docs URL: %s" % url)

        info("Reading Google Sheets CSV from %s" % url)
        return pd.read_csv(
            url,
            index_col=self.primary_key_columns,
            usecols=list(self.columns.keys()) if self.columns else None,
            **self.df_kwargs,
        )


def datatable_from_config(name, config, schema=None, **kwargs):
    """Factory to create an AdHocDataTable from a given config. The type of the
    AdHocDataTable created will be inferred from the config["url"] param.

    **Parameters:**

    * **name** - (*str*) The name of the table
    * **config** - (*dict*) The configuration of the table
    * **schema** - (*str, optional*) The schema in which the table resides
    * **kwargs** - Passed to init of the particular AdHocDataTable class

    **Returns:**

    (*AdHocDataTable*) - Return the created AdHocDataTable (subclass)

    """
    url = config["data_url"]
    if url.endswith("csv"):
        cls = CSVDataTable
    elif url.endswith("xlsx") or url.endswith("xls"):
        cls = ExcelDataTable
    elif url.endswith("json"):
        cls = JSONDataTable
    elif url.endswith("html"):
        cls = HTMLDataTable
    elif "docs.google.com" in url:
        cls = GoogleSheetsDataTable
    else:
        raise AssertionError("Unrecognized data url extension: %s" % url)

    kwargs.update(config.get("adhoc_table_options", {}))

    return cls(
        name,
        url,
        config["type"],
        config.get("columns", None),
        primary_key=config.get("primary_key", None),
        parent=config.get("parent", None),
        if_exists=config.get("if_exists", IfExistsModes.FAIL),
        drop_dupes=config.get("drop_dupes", False),
        convert_types=config.get("convert_types", None),
        fillna_value=config.get("fillna_value", None),
        use_full_column_names=config.get("use_full_column_names", False),
        schema=schema,
        **kwargs,
    )
