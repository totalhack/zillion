from collections import OrderedDict
from concurrent.futures import as_completed, ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
import decimal
import logging
import random
from sqlite3 import connect, Row
import threading
import time
import uuid

import numpy as np
import pandas as pd
import sqlalchemy as sa
import sqlparse
from stopit import async_raise
from tlbx import is_int, st

from zillion.configs import default_field_display_name
from zillion.core import *
from zillion.field import (
    FormulaDimension,
    get_table_fields,
    get_table_field_column,
    FormulaField,
    FIELD_VALUE_CHECK_OPERATIONS,
)
from zillion.model import zillion_engine, ReportSpecs
from zillion.sql_utils import (
    ExplainJSON,
    sqla_compile,
    get_sqla_criterion_expr,
    to_sqlite_type,
    type_string_to_sa_type,
)

logging.getLogger(name="stopit").setLevel(logging.ERROR)

MAX_REPORT_DEPTH = 3
PANDAS_ROLLUP_AGGR_TRANSLATION = {
    AggregationTypes.COUNT: "sum",
    AggregationTypes.COUNT_DISTINCT: "sum",
}


def _debug_enabled():
    return default_logger.isEnabledFor(logging.DEBUG)


def _quote_sqlite_ident(name):
    return '"' + str(name).replace('"', '""') + '"'


def _normalize_row_key_value(value):
    if value is None:
        return "N"
    if isinstance(value, bool):
        text = "1" if value else "0"
        return f"V{len(text)}:{text}"
    if isinstance(value, decimal.Decimal):
        if value.is_finite() and value == int(value):
            value = int(value)
        else:
            value = float(value)
    elif isinstance(value, float) and value.is_integer():
        value = int(value)
    text = str(value)
    return f"V{len(text)}:{text}"


def _extract_top_level_and_conjuncts(tokens):
    """Split a flat token stream into top-level AND conjuncts, preserving
    BETWEEN ... AND ... as a single conjunct and unwrapping outer parentheses."""
    if not tokens:
        return []

    # Unwrap balanced outer parentheses around the entire token slice.
    while (
        len(tokens) >= 2
        and tokens[0][1] == "("
        and tokens[-1][1] == ")"
    ):
        depth = 0
        wraps_all = True
        for i, (_, val) in enumerate(tokens):
            if val == "(":
                depth += 1
            elif val == ")":
                depth -= 1
                if depth == 0 and i < len(tokens) - 1:
                    wraps_all = False
                    break
        if wraps_all and depth == 0:
            tokens = tokens[1:-1]
        else:
            break

    conjuncts = []
    current = []
    depth = 0
    in_between = False
    for tok in tokens:
        token_type, value = tok
        if value == "(":
            depth += 1
            current.append(tok)
        elif value == ")":
            depth = max(0, depth - 1)
            current.append(tok)
        elif depth == 0 and token_type in sqlparse.tokens.Keyword:
            upper = value.upper()
            if upper == "BETWEEN":
                in_between = True
                current.append(tok)
            elif upper == "AND":
                if in_between:
                    in_between = False
                    current.append(tok)
                else:
                    if current:
                        conjuncts.append(current)
                        current = []
            else:
                current.append(tok)
        else:
            current.append(tok)
    if current:
        conjuncts.append(current)

    if len(conjuncts) == 1:
        return conjuncts

    expanded = []
    for conjunct in conjuncts:
        expanded.extend(_extract_top_level_and_conjuncts(conjunct))
    return expanded


class ExecutionStateMixin:
    """A mixin to manage the state of a report or query"""

    def __init__(self):
        self._lock = threading.RLock()
        self._state = None

    @property
    def _ready(self):
        """Return True if in the ready state"""
        return self._state == ExecutionState.READY

    @property
    def _querying(self):
        """Return True if in the querying state"""
        return self._state == ExecutionState.QUERYING

    @property
    def _killed(self):
        """Return True if in the killed state"""
        return self._state == ExecutionState.KILLED

    @contextmanager
    def _get_lock(self, timeout=None):
        """Acquire the lock for this object

        **Parameters:**

        * **timeout** - (*float, optional*) A timeout to wait trying to acquire
        the lock

        """
        timeout = timeout or -1  # convert to `acquire` default if falsey

        result = self._lock.acquire(timeout=timeout)
        if not result:
            raise ExecutionLockException("lock wait timeout after %.3fs" % timeout)

        try:
            yield
        finally:
            self._lock.release()

    def _raise_if_killed(self, timeout=None):
        """Raise an exception if in the killed state

        **Parameters:**

        * **timeout** - (*float, optional*) A timeout to wait trying to acquire
        the lock

        """
        with self._get_lock(timeout=timeout):
            if self._killed:
                raise ExecutionKilledException

    def _get_state(self):
        """Get the current object state"""
        return self._state

    def _set_state(
        self,
        state,
        timeout=None,
        assert_ready=False,
        raise_if_killed=False,
        set_if_killed=False,
    ):
        """Set the current object state

        **Parameters:**

        * **state** - (*str*) A valid ExecutionState
        * **timeout** - (*float, optional*) A timeout to wait trying to acquire
        the lock
        * **assert_ready** - (*bool, optional*) Raise an exception if not in the
        ready state when called
        * **raise_if_killed** - (*bool, optional*) Raise an exception if in the
        killed state
        * **set_if_killed** - (*bool, optional*) Set the execution state even if
        killed

        """
        raiseifnot(
            state in get_class_var_values(ExecutionState),
            "Invalid state value: %s" % state,
        )
        cls_name = self.__class__.__name__

        with self._get_lock(timeout=timeout):
            if assert_ready:
                raiseifnot(
                    self._ready,
                    "%s: expected ready state, got: %s" % (cls_name, self._state),
                )

            if raise_if_killed:
                try:
                    self._raise_if_killed()
                except ExecutionKilledException:
                    if set_if_killed:
                        dbg(
                            "%s: state transition: %s -> %s"
                            % (cls_name, self._state, state)
                        )
                        self._state = state
                    raise

            dbg("%s: state transition: %s -> %s" % (cls_name, self._state, state))
            self._state = state


class DataSourceQuery(ExecutionStateMixin, PrintMixin):
    """Build a query to run against a particular datasource

    **Parameters:**

    * **warehouse** - (*Warehouse*) A zillion warehouse
    * **metrics** - (*OrderedDict*) An OrderedDict mapping metric names to
    Metric objects
    * **dimensions** - (*OrderedDict*) An OrderedDict mapping dimension names to
    Dimension objects
    * **criteria** - (*list*) A list of criteria to be applied when querying.
    See the Report docs for more details.
    * **table_set** - (*TableSet*) Build the query against this set of tables
    that supports the requested metrics and grain

    """

    repr_attrs = ["metrics", "dimensions", "criteria"]

    @initializer
    def __init__(self, warehouse, metrics, dimensions, criteria, table_set):
        self._conn = None
        self.field_map = {}
        self.metrics = metrics or {}
        self.dimensions = dimensions or {}
        self.select = self._build_select()
        super().__init__()
        self._set_state(ExecutionState.READY)

    def get_datasource(self):
        """Get a reference to the datasource for this query"""
        return self.table_set.datasource

    def get_datasource_name(self):
        """Get the name of the datasource used in this query"""
        return self.get_datasource().name

    def get_tables(self):
        """Get a reference to the tables used in this query"""
        ds = self.get_datasource()
        if not self.table_set.join:
            return [self.table_set.ds_table]
        return [ds.get_table(name) for name in self.table_set.join.table_names]

    def get_dialect_name(self):
        """Get the name of the datasource dialect"""
        return self._get_bind().dialect.name

    def covers_metric(self, metric):
        """Check whether a metric is covered in this query

        **Parameters:**

        * **metric** - (*str*) A metric name

        **Returns:**

        (*bool*) - True if this metric is covered in this query

        """
        if metric in self.table_set.get_covered_metrics(self.warehouse):
            return True
        return False

    def covers_field(self, field):
        """Check whether a field is covered in this query

        **Parameters:**

        * **field** - (*str*) A field name

        **Returns:**

        (*bool*) - True if this field is covered in this query

        """
        if field in self.table_set.get_covered_fields():
            return True
        return False

    def add_metric(self, metric, adhoc_fms=None):
        """Add a metric to this query

        **Parameters:**

        * **metric** - (*str*) A metric name
        * **adhoc_fms** - (*list, optional*) A list of adhoc FieldManagers

        """
        raiseifnot(
            self.covers_metric(metric), "Metric %s can not be covered by query" % metric
        )
        self.table_set.target_fields.add(metric)
        # TODO: this implies metrics defined on multiple levels will
        # favor warehouse-level definition.
        self.metrics[metric] = self.warehouse.get_metric(metric, adhoc_fms=adhoc_fms)
        expression = self._get_field_expression(metric)
        self.select = self.select.column(expression)
        if self._select_without_prefix is not None:
            self._select_without_prefix = self._select_without_prefix.column(expression)

    def get_conn(self):
        """Get a connection to this query's datasource"""
        bind = self._get_bind()
        conn = bind.connect()
        return conn

    def execute(self, timeout=None, label=None):
        """Execute the datasource query

        **Parameters:**

        * **timeout** - (*float, optional*) A query timeout in seconds
        * **label** - (*str, optional*) A label to apply to the SQL query

        **Returns:**

        (*DataSourceQueryResult*) - The result of the SQL query

        """
        start = time.time()
        is_timeout = False
        t = None

        self._set_state(ExecutionState.QUERYING, assert_ready=True)

        try:
            with self._get_lock():
                raiseif(self._conn, "Called execute with active query connection")
            conn = self.get_conn()
            with self._get_lock():
                if self._killed:
                    try:
                        conn.close()
                    except Exception as e:
                        warn("Exception on connection close: %s" % str(e))
                    raise ExecutionKilledException
                self._conn = conn

            if label:
                self.select = self.select.comment(label)
                if self._select_without_prefix is not None:
                    self._select_without_prefix = self._select_without_prefix.comment(
                        label
                    )

            try:

                def do_timeout(main_thread):
                    nonlocal is_timeout
                    is_timeout = True
                    self.kill(main_thread=main_thread)

                if timeout:
                    main_thread = threading.current_thread()
                    t = threading.Timer(timeout, lambda: do_timeout(main_thread))
                    t.start()

                try:
                    self._analyze_query_prefix()
                    self._raise_if_killed()
                    if _debug_enabled():
                        dbg("\n" + self._format_query())
                    result = self._conn.execute(self.select)
                    data = result.fetchall()
                except Exception as e:
                    if not is_timeout:
                        raise

                    diff = time.time() - start
                    with self._get_lock():
                        active_conn = self._conn
                    if active_conn is not None:
                        active_conn.invalidate()
                    raise DataSourceQueryTimeoutException(
                        "query timed out after %.3fs" % diff
                    )
                finally:
                    if t:
                        t.cancel()
            finally:
                with self._get_lock():
                    active_conn = self._conn
                    self._conn = None
                if active_conn is not None:
                    try:
                        active_conn.close()
                    except Exception as e:
                        warn("Exception on connection close: %s" % str(e))

            diff = time.time() - start
            dbg("Got %d rows in %.3fs" % (len(data), diff))
            return DataSourceQueryResult(self, data, diff)
        finally:
            raise_if_killed = not is_timeout
            self._set_state(
                ExecutionState.READY,
                raise_if_killed=raise_if_killed,
                set_if_killed=True,
            )

    def kill(self, main_thread=None):
        """Kill this datasource query

        **Parameters:**

        * **main_thread** - (*Thread, optional*) A reference to the thread that
        started the query. This is used as a backup for dialects that don't have
        a supported way to kill a query. An exception will be asynchronously
        raised in this thread. It is not guaranteed to actually interrupt the
        query.

        """
        with self._get_lock():
            if self._ready:
                warn("kill called on query that isn't running")
                return

            if self._killed:
                warn("kill called on query already being killed")
                return

            self._set_state(ExecutionState.KILLED)
            conn = self._conn

        if conn is None:
            dbg("kill called before connection became active; state marked killed")
            return

        try:
            raw_conn = conn.connection
        except Exception:
            dbg("kill connection already closed/invalidated")
            return

        if raw_conn is None:
            return

        dialect = self.get_dialect_name()
        dbg("Attempting kill on %s conn: %s" % (dialect, conn))

        if dialect == "mysql" and callable(getattr(raw_conn, "thread_id", None)):
            kill_conn = self.get_conn()
            conn_id = raw_conn.thread_id()
            try:
                kill_conn.execute("kill {}".format(conn_id))
            finally:
                kill_conn.close()
        elif dialect == "sqlite" and callable(getattr(raw_conn, "interrupt", None)):
            raw_conn.interrupt()
        elif dialect == "postgresql" and callable(getattr(raw_conn, "cancel", None)):
            raw_conn.cancel()  # TODO: assumes psycopg2
        elif main_thread:
            # This isn't guaranteed to work as the thread may be waiting for
            # an external resource to finish, but worth a shot.
            warn("Trying async raise for unsupported dialect=%s" % dialect)
            async_raise(main_thread.ident, ExecutionKilledException)
        else:
            raise UnsupportedKillException("No kill support for dialect=%s" % dialect)

    def _format_query(self):
        """Return a formatted query string"""
        return sqlformat(sqla_compile(self.select))

    def _get_bind(self):
        """Get a connection to the datasource"""
        ds = self.get_datasource()
        raiseifnot(
            ds.metadata.bind,
            'Datasource "%s" does not have metadata.bind set' % ds.name,
        )
        return ds.metadata.bind

    def _add_prefix_with(self, select):
        """Prefix the query if any tables or the datasource says so"""
        prefix_with = None
        for table in self.get_tables():
            if table.zillion.prefix_with:
                # First table takes precedence
                prefix_with = table.zillion.prefix_with
                dbg(f"Found prefix {prefix_with} from table {table.name}")
                break

        prefix_with = prefix_with or self.get_datasource().prefix_with
        self._query_prefix = prefix_with
        self._select_without_prefix = select if prefix_with else None
        if prefix_with:
            dbg(f"Prefixing query with: {prefix_with}")
            select = select.prefix_with(prefix_with)
        return select

    def _get_query_cost(self, select):
        """Read MySQL's estimated query cost, without running the SELECT."""
        result = self._conn.execute(ExplainJSON(select))
        try:
            plan = json.loads(result.scalar())
        finally:
            result.close()
        cost = decimal.Decimal(str(plan["query_block"]["cost_info"]["query_cost"]))
        if not cost.is_finite() or cost < 0:
            raise ValueError("Invalid estimated query cost")
        self._query_cost_plan = plan
        return cost

    @staticmethod
    def _get_plan_join_tables(plan):
        """Read the top-level join order without descending into subqueries."""
        block = (plan or {}).get("query_block", {})
        while "nested_loop" not in block:
            wrapper = next(
                (
                    name
                    for name in (
                        "grouping_operation",
                        "ordering_operation",
                        "duplicates_removal",
                    )
                    if name in block
                ),
                None,
            )
            if wrapper is None:
                return []
            block = block[wrapper]
        joins = block["nested_loop"]
        if not all(isinstance(join.get("table"), dict) for join in joins):
            return []
        return [join["table"] for join in joins]

    @staticmethod
    def _has_date_range_scan(table):
        """Recognize an ISO lower date bound on a range index column."""
        if table.get("access_type") != "range":
            return False
        key_parts = set(table.get("used_key_parts", []))
        if not key_parts:
            return False

        for name in ("index_condition", "attached_condition"):
            condition = table.get(name, "")
            if not condition:
                continue
            tokens = [
                (token_type, value)
                for token_type, value in sqlparse.lexer.tokenize(condition)
                if token_type not in sqlparse.tokens.Whitespace
                and token_type not in sqlparse.tokens.Comment
            ]
            for conjunct in _extract_top_level_and_conjuncts(tokens):
                # Reject any conjunct that contains OR / NOT / XOR so negated
                # or disjunctive date bounds are never trusted, while allowing
                # unrelated OR / NOT predicates in sibling AND conjuncts.
                if any(
                    ttype in sqlparse.tokens.Keyword
                    and val.upper() in ("OR", "NOT", "XOR")
                    for ttype, val in conjunct
                ):
                    continue

                column = None
                comparison = None
                for token_type, value in conjunct:
                    if token_type in sqlparse.tokens.Name:
                        identifier = value.strip('`"')
                        if identifier in key_parts:
                            column = identifier
                            comparison = None
                    elif token_type in sqlparse.tokens.Operator.Comparison:
                        if column is not None and comparison is None:
                            comparison = value
                    elif token_type in sqlparse.tokens.Keyword:
                        upper = value.upper()
                        if upper == "BETWEEN" and column is not None and comparison is None:
                            comparison = "BETWEEN"
                        elif upper == "AND":
                            column = comparison = None
                    elif token_type in sqlparse.tokens.Literal.String.Single:
                        if column is None or comparison not in (
                            ">",
                            ">=",
                            "<",
                            "<=",
                            "BETWEEN",
                        ):
                            continue
                        try:
                            datetime.fromisoformat(value[1:-1])
                        except ValueError:
                            continue
                        if comparison in (">", ">=", "BETWEEN"):
                            return True
                        column = comparison = None
        return False

    def _should_keep_range_prefix(self, prefixed_plan, unprefixed_plan):
        """Protect date-first range access from downstream lookups after fan-out."""
        if str(self._query_prefix).strip().upper() != "STRAIGHT_JOIN":
            return False
        prefixed_tables = self._get_plan_join_tables(prefixed_plan)
        unprefixed_tables = self._get_plan_join_tables(unprefixed_plan)
        if not prefixed_tables or not unprefixed_tables:
            return False
        driver = prefixed_tables[0]
        if not self._has_date_range_scan(driver):
            return False
        driver_positions = [
            position
            for position, table in enumerate(unprefixed_tables)
            if table.get("table_name") == driver.get("table_name")
        ]
        if len(driver_positions) != 1 or driver_positions[0] < 2:
            return False
        alternative_fact = unprefixed_tables[driver_positions[0]]
        if alternative_fact.get("access_type") not in ("eq_ref", "ref", "ref_or_null"):
            return False
        return any(
            table.get("access_type") in ("ref", "ref_or_null")
            for table in unprefixed_tables[1 : driver_positions[0]]
        )

    def _analyze_query_prefix(self):
        """Drop a MySQL query prefix only for a sufficiently cheaper estimated plan."""
        enabled = zillion_config.get(
            "DATASOURCE_QUERY_ANALYZE_PREFIX",
            DATASOURCE_QUERY_PREFIX_ANALYSIS_DEFAULTS[
                "DATASOURCE_QUERY_ANALYZE_PREFIX"
            ],
        )
        if str(enabled).strip().lower() not in ("true", "1", "yes", "on"):
            return
        if not self._query_prefix or self.get_dialect_name() != "mysql":
            return

        try:
            ratio = decimal.Decimal(
                str(
                    zillion_config.get(
                        "DATASOURCE_QUERY_PREFIX_COST_RATIO",
                        DATASOURCE_QUERY_PREFIX_ANALYSIS_DEFAULTS[
                            "DATASOURCE_QUERY_PREFIX_COST_RATIO"
                        ],
                    )
                )
            )
            min_difference = decimal.Decimal(
                str(
                    zillion_config.get(
                        "DATASOURCE_QUERY_PREFIX_MIN_COST_DIFFERENCE",
                        DATASOURCE_QUERY_PREFIX_ANALYSIS_DEFAULTS[
                            "DATASOURCE_QUERY_PREFIX_MIN_COST_DIFFERENCE"
                        ],
                    )
                )
            )
            if not ratio.is_finite() or ratio <= 1:
                raise ValueError("Prefix cost ratio must be finite and greater than 1")
            if not min_difference.is_finite() or min_difference < 0:
                raise ValueError(
                    "Minimum prefix cost difference must be finite and nonnegative"
                )

            self._query_cost_plan = None
            prefixed_cost = self._get_query_cost(self.select)
            prefixed_plan = self._query_cost_plan
            self._raise_if_killed()
            self._query_cost_plan = None
            unprefixed_cost = self._get_query_cost(self._select_without_prefix)
            unprefixed_plan = self._query_cost_plan
            self._raise_if_killed()
            drop_prefix = (
                prefixed_cost > unprefixed_cost
                and prefixed_cost >= ratio * unprefixed_cost
                and prefixed_cost - unprefixed_cost >= min_difference
            )
            if drop_prefix and self._should_keep_range_prefix(
                prefixed_plan, unprefixed_plan
            ):
                info(
                    "Keeping query prefix %s: alternative replaces a leading "
                    "date range scan with downstream lookups after a nonunique join"
                    % self._query_prefix
                )
                drop_prefix = False
        except Exception as exc:
            if self._killed or (
                isinstance(exc, sa.exc.DBAPIError) and exc.connection_invalidated
            ):
                raise
            warn("Could not analyze query prefix; keeping original query: %s" % exc)
            return

        dbg(
            "Query prefix %s: prefixed cost=%s, unprefixed cost=%s, drop=%s"
            % (self._query_prefix, prefixed_cost, unprefixed_cost, drop_prefix)
        )
        if drop_prefix:
            info(
                "Dropping query prefix %s: estimated cost %s -> %s"
                % (self._query_prefix, prefixed_cost, unprefixed_cost)
            )
            self.select = self._select_without_prefix
            self._select_without_prefix = None
            self._query_prefix = None

    def _build_select(self):
        """Build the select for this datasource query"""
        # https://docs.sqlalchemy.org/en/latest/core/selectable.html
        select = sa.select()

        join = self._get_join()
        select = select.select_from(join)

        for dimension in self.dimensions:
            select = select.column(self._get_field_expression(dimension))

        for metric in self.metrics:
            select = select.column(self._get_field_expression(metric))

        select = self._add_where(select)
        select = self._add_group_by(select)
        select = self._add_prefix_with(select)
        return select

    def _get_field(self, name):
        """Get a reference to a field that is part of this query

        **Parameters:**

        * **name** - (*str*) A field name

        **Returns:**

        (*Field*) - A Field object

        """
        if name in self.metrics:
            return self.metrics[name]

        if name in self.dimensions:
            return self.dimensions[name]

        for row in self.criteria:
            if row[0].name == name:
                return row[0]

        raise ZillionException("Could not find field for DataSourceQuery: %s" % name)

    def _column_for_field(self, field, table=None):
        """Get the column that will be providing this field

        **Parameters:**

        * **field** - (*str*) A field name
        * **table** - (*Table, optional*) Limit the search to this table

        **Returns:**

        (*SQLALchemy column*) - The table column that provides this field

        """
        ts = self.table_set

        if table is not None:
            column = get_table_field_column(
                ts.datasource.get_table(table.fullname), field
            )
        else:
            if ts.join and field in ts.join.field_map:
                column = ts.join.field_map[field]
            elif field in get_table_fields(
                ts.datasource.get_table(ts.ds_table.fullname)
            ):
                column = self._column_for_field(field, table=ts.ds_table)
            else:
                raise ZillionException(
                    "Could not determine column for field %s" % field
                )

        self.field_map[field] = column
        return column

    def _get_field_expression(self, field, label=True):
        """Get the expression for this field

        **Parameters:**

        * **field** - (*str*) A field name to get an expression for
        * **label** - (*bool, optional*) If True, label the expression with the
        field name

        **Returns:**

        (*str*) - A string representing the field SQL expression

        """
        column = self._column_for_field(field)
        field_obj = self._get_field(field)
        return field_obj.get_ds_expression(column, label=label)

    def _get_join(self):
        """Get a SQLAlchemy join for this query"""
        ts = self.table_set
        sqla_join = None
        last_table = None
        joined_tables = set()

        if not ts.join:
            return ts.ds_table

        for join_part in ts.join.join_parts:
            for table_name in join_part.table_names:
                table = ts.datasource.get_table(table_name)

                if sqla_join is None:
                    sqla_join = table
                    last_table = table
                    joined_tables.add(table_name)
                    continue

                if table == last_table:
                    continue

                if table_name == ts.ds_table.fullname:
                    # If we come across the main table again we assume it's an orthogonal
                    # join to find other dimensions and "restart" the join from there.
                    # XXX: there is likely a better way to handle this.
                    raiseifnot(
                        table_name in joined_tables,
                        f"Main table_set table {table_name} was expected to be in joined_tables {joined_tables}",
                    )
                    last_table = table
                    continue

                if table_name in joined_tables:
                    # This table is already included in the join, assume it is safe to reuse
                    # XXX: could use more testing to confirm this is always safe
                    last_table = table
                    continue

                joined_tables.add(table_name)

                conditions = []
                for field in join_part.join_fields:
                    last_column = self._column_for_field(field, table=last_table)
                    column = self._column_for_field(field, table=table)
                    conditions.append(column == last_column)
                sqla_join = sqla_join.outerjoin(table, sa.and_(*tuple(conditions)))
                last_table = table

        return sqla_join

    def _convert_criteria(self, field, conversion, value):
        """Convert the values of a criteria according to the conversion formulas
        provided for this field. A single criteria may expand into multiple criteria."""
        final_criteria = []
        for new_op, new_values in conversion:
            if new_op in ("or", "not"):
                sub_criteria = self._convert_criteria(field, new_values, value)
                final_criteria.append((field.name, new_op, sub_criteria))
                continue

            if not isinstance(new_values, (list, tuple)):
                new_values = [new_values]

            fmt_values = []
            for new_value in new_values:
                # Substitute the original value(s) into the formula
                if not isinstance(value, (list, tuple)):
                    orig_values = [value]
                else:
                    orig_values = value[:]
                if callable(new_value):
                    new_value = new_value(orig_values)
                else:
                    new_value = sa.text(new_value)
                    if new_value._bindparams:
                        new_value = new_value.bindparams(
                            **{
                                str(i): v
                                for i, v in enumerate(orig_values)
                                if str(i) in new_value._bindparams
                            }
                        )
                fmt_values.append(new_value)
            final_criteria.append((field.name, new_op, fmt_values))
        return final_criteria

    def _add_where(self, select):
        """Add a where clause to a SQLAlchemy select"""
        if not self.criteria:
            return select

        for row in self.criteria:
            # A single criteria may be converted into multiple criteria
            # with column criteria conversions.
            field, op, value = row
            column = self._column_for_field(field.name)

            if op in FIELD_VALUE_CHECK_OPERATIONS and not field.is_valid_value(
                self.warehouse.id, value
            ):
                raise InvalidDimensionValueException(
                    "Invalid criteria value '%s' for dimension '%s'"
                    % (value, field.name)
                )

            conv = column.zillion.get_criteria_conversion(field.name, op)
            if conv:
                expr = field.get_ds_expression(column, label=False, ignore_formula=True)
                if value is None:
                    # HACK: workaround for when conversion fields are filtered against None.
                    # SQLAlchemy v1.3 pukes instead of using NULL when compiling the query.
                    final_criteria = [(field, op, None)]
                else:
                    final_criteria = self._convert_criteria(field, conv, value)
            else:
                expr = self._get_field_expression(field.name, label=False)
                final_criteria = [row]

            for criteria in final_criteria:
                criterion = sa.and_(get_sqla_criterion_expr(expr, criteria))
                select = select.where(criterion)

        return select

    def _add_group_by(self, select):
        """Add a group by clause to a SQLAlchemy select"""
        if not self.dimensions:
            return select
        return select.group_by(
            *[sa.text(str(x)) for x in range(1, len(self.dimensions) + 1)]
        )

    def _add_order_by(self, select, asc=True):
        """Add an order by clause to a SQLAlchemy select"""
        if not self.dimensions:
            return select
        order_func = sa.asc
        if not asc:
            order_func = sa.desc
        return select.order_by(*[order_func(sa.text(x)) for x in self.dimensions])


class DataSourceQuerySummary(PrintMixin):
    """A summary of the execution results for a DataSourceQuery

    **Parameters:**

    * **query** - (*DataSourceQuery*) The DataSourceQuery that was executed
    * **data** - (*iterable*) The result rows
    * **duration** - (*float*) The duration of the query execution in seconds

    """

    repr_attrs = ["datasource_name", "rowcount", "duration"]

    def __init__(self, query, data, duration):
        self.datasource_name = query.get_datasource_name()
        self.metrics = query.metrics
        self.dimensions = query.dimensions
        self.select = query.select
        self.duration = round(duration, 4)
        self.rowcount = len(data)

    def format(self):
        """Return a formatted summary of the DataSourceQuery results"""
        sql = self._format_query()
        parts = [
            "%s" % sql,
            "\n%d rows in %.4f seconds" % (self.rowcount, self.duration),
            "Datasource: %s" % self.datasource_name,
            "Metrics: %s" % list(self.metrics),
            "Dimensions: %s" % list(self.dimensions),
        ]
        return "\n".join(parts)

    def _format_query(self):
        """Return a formatted SQL query for the select that was executed"""
        return sqlformat(sqla_compile(self.select))


class DataSourceQueryResult(PrintMixin):
    """The results for a DataSourceQuery

    **Parameters:**

    * **query** - (*DataSourceQuery*) The DataSourceQuery that was executed
    * **data** - (*iterable*) The result rows
    * **duration** - (*float*) The duration of the query execution in seconds

    """

    repr_attrs = ["summary"]

    def __init__(self, query, data, duration):
        self.query = query
        self.data = data
        self.summary = DataSourceQuerySummary(query, data, duration)


class BaseCombinedResult:
    """A combination of datasource query results

    **Parameters:**

    * **warehouse** - (*Warehouse*) A zillion warehouse
    * **ds_query_results** - (*list*) A list of DataSourceQueryResult objects
    * **primary_ds_dimensions** - (*list*) A list of dimensions that will be
    used to create the hash primary key of the combined result table
    * **adhoc_datasources** - (*list, optional*) A list of FieldManagers
    specific to this combined result

    """

    @initializer
    def __init__(
        self, warehouse, ds_query_results, primary_ds_dimensions, adhoc_datasources=None
    ):
        self.conn = self.get_conn()
        self.cursor = self.get_cursor(self.conn)
        self.warnings = []
        self.adhoc_datasources = adhoc_datasources or []
        self.table_name = "zillion_%s_%s" % (
            str(time.time()).replace(".", "_"),
            random.randint(0, int(1e9)),
        )
        self.primary_ds_dimensions = (
            orderedsetify(primary_ds_dimensions) if primary_ds_dimensions else []
        )
        self.ds_dimensions, self.ds_metrics = self._get_fields()
        self.create_table()
        self.load_table()

    def get_conn(self):
        """Get a database connection to the combined result database"""
        raise NotImplementedError

    def get_cursor(self, conn):
        """Get a cursor from a database connection"""
        raise NotImplementedError

    def create_table(self):
        """Create the combined result table"""
        raise NotImplementedError

    def load_table(self):
        """Load the combined result table"""
        raise NotImplementedError

    def clean_up(self):
        """Clean up any resources that can/should be cleaned up"""
        raise NotImplementedError

    def add_warning(self, msg, log=True):
        if log:
            warn(msg)
        self.warnings.append(msg)

    def ifnull_clause(self, column_clause, ifnull_value):
        """Produce an ifnull clause specific to this database dialect"""
        raise NotImplementedError

    def get_metric_clause(self, metric, has_formula_dims):
        """Get a select clause for a metric including aggregation"""
        raise NotImplementedError

    def get_final_result(
        self,
        metrics,
        dimensions,
        row_filters,
        rollup,
        pivot,
        order_by,
        limit,
        limit_first,
    ):
        """Get the final result from the combined result table"""
        raise NotImplementedError

    def _get_row_hash(self, row):
        """Get a canonical, collision-free primary key string for the row.

        Numeric equivalents across datasources (e.g. `1`, `1.0`,
        `Decimal('1.00')`) are normalized to the same canonical key while
        preserving type/null distinctions (e.g. `None` vs `'None'`) and
        avoiding delimiter or hash collisions.

        **Parameters:**

        * **row** - (*iterable*) A query result row. It is assumed the primary
        datasource dimensions are the first columns in each row, and that the
        column order is consistent between rows.

        **Returns:**

        (*str*) - A canonical key representing this row.

        """
        return "".join(
            _normalize_row_key_value(x) for x in row[: len(self.primary_ds_dimensions)]
        )

    def _postprocess_final_df(
        self,
        df,
        metrics,
        dimensions,
        row_filters,
        rollup,
        pivot,
        order_by,
        limit,
        limit_first,
        technicals,
        rounding,
        only_weighted_metrics=None,
    ):
        """Apply technicals, rollups, rounding, sorting, row filters, limits,
        and pivoting to the combined DataFrame."""
        if technicals and not df.empty:
            df = self._apply_technicals(df, technicals, rounding)

        if limit_first:
            df = self._apply_limits(df, row_filters, limit, metrics, dimensions)

        if rollup and not df.empty:
            df = self._apply_rollup(df, rollup, metrics, dimensions)

        if only_weighted_metrics:
            df.drop(columns=only_weighted_metrics, inplace=True)

        if rounding and not df.empty:
            df = self._apply_rounding(df, rounding)

        if order_by and not (df.empty and df.index.empty):
            ob_fields = []
            ascending = []
            for row in order_by:
                field, ob_type = row
                ob_fields.append(field)
                ascending.append(True if ob_type == OrderByTypes.ASC else False)
            df = df.sort_values(
                by=ob_fields, ascending=ascending, key=lambda x: self._sort(x, rollup)
            )

        if not limit_first:
            df = self._apply_limits(df, row_filters, limit, metrics, dimensions)

        if pivot and not df.empty:
            df = df.unstack(pivot)

        return df

    @staticmethod
    def _round_object_value(value, decimals):
        if value is None or isinstance(value, bool):
            return value
        if isinstance(value, decimal.Decimal):
            if value.is_nan() or value.is_infinite():
                return value
            rounded = round(float(value), decimals)
            return 0.0 if rounded == 0 else rounded
        if isinstance(value, (int, float, np.number)):
            if pd.isna(value) or not np.isfinite(value):
                return value
            rounded = round(float(value), decimals)
            return 0.0 if rounded == 0 else rounded
        return value

    def _apply_rounding(self, df, rounding):
        """Round metric columns, including object-dtype numeric values, and normalize -0.0."""
        df = df.round(rounding)
        for col, decimals in rounding.items():
            if col not in df.columns:
                continue
            series = df[col]
            if pd.api.types.is_float_dtype(series):
                df[col] = series + 0.0
            elif series.dtype == object:
                df[col] = series.map(
                    lambda v, d=decimals: self._round_object_value(v, d)
                )
        return df

    def _sort(self, series, rollup):
        """Apply custom sort logic to a pandas Series if possible"""
        field = self.warehouse.get_field(
            series.name, adhoc_fms=self.adhoc_datasources
        )
        if not getattr(field, "sorter", None):
            # Try to sort null values to the start
            series = series.fillna(float("-inf"))
            if rollup:
                py_type = type_string_to_sa_type(field.type).python_type
                if py_type in [int, float]:
                    # Convert rollups to inf so they sort to the bottom
                    return series.replace(ROLLUP_INDEX_LABEL, float("inf"))
            return series
        return field.sort(self.warehouse.id, series)

    def _wavg(self, d, w, raise_on_zero_div_error=False):
        valid = d.notna() & w.notna()
        w_sum = w[valid].sum()
        if w_sum == 0 or pd.isna(w_sum):
            if raise_on_zero_div_error:
                raise ZeroDivisionError(
                    f"Zero total weight during wavg for field '{d.name}'"
                )
            self.add_warning(
                f"ZeroDivisionError during wavg for field '{d.name}', using simple mean instead"
            )
            return d.mean()  # Return mean if there are no weights
        return (d[valid] * w[valid]).sum() / w_sum

    def _apply_row_filters(self, df, row_filters, metrics, dimensions):
        """Apply row level filters to the final result DataFrame using
        parameterized pandas `DataFrame.query` expressions."""
        filter_parts = []
        local_dict = {}
        fields = {}
        fields.update(metrics)
        fields.update(dimensions)

        for idx, row_filter in enumerate(row_filters):
            field, op, value = row_filter
            if field not in fields:
                self.add_warning(
                    'Row filter field "%s" is not in result table, ignoring filter'
                    % field
                )
                continue

            raiseifnot(
                op in ROW_FILTER_OPERATIONS, "Invalid row filter operation: %s" % op
            )
            if op == "=":
                op = "=="  # pandas expects this for comparison

            if fields[field].type:
                sa_type = type_string_to_sa_type(fields[field].type)
                py_type = sa_type.python_type
            else:
                # It's a formula field which doesn't have a type, so we default to float.
                py_type = float

            if not isinstance(value, py_type):
                try:
                    value = py_type(value)
                except Exception:
                    raise ZillionException(
                        "Row filter for field '%s' has invalid value type %s and could not be converted to %s"
                        % (field, type(value), py_type)
                    )

            if isinstance(value, decimal.Decimal):
                value = float(value)

            var_name = f"_zillion_rf_{idx}"
            local_dict[var_name] = value
            filter_parts.append(f"(`{field}` {op} @{var_name})")

        if not filter_parts:
            return df

        result = df.query(" and ".join(filter_parts), local_dict=local_dict)
        # https://stackoverflow.com/questions/28772494/how-do-you-update-the-levels-of-a-pandas-multiindex-after-slicing-its-dataframe
        if dimensions and len(dimensions) > 1:
            result.index = result.index.remove_unused_levels()
        return result

    def _get_multi_rollup_df(self, df, rollup, dimensions, aggrs, wavgs):
        """Calculate and insert multi level rollup rows to a DataFrame using
        vectorized groupby aggregations (including vectorized weighted averages)."""
        level_aggrs = [df]
        dim_names = list(dimensions.keys())

        # HACK: pandas has a bug when grouping MultiIndex with NaNs as values
        if isinstance(df.index, pd.MultiIndex):
            df.index = pd.MultiIndex.from_frame(
                df.index.to_frame().fillna(NAN_DIMENSION_VALUE_LABEL)
            )
        else:
            df.index = df.index.fillna(NAN_DIMENSION_VALUE_LABEL)

        work_aggrs = dict(aggrs)
        wavg_helper_cols = []
        if wavgs:
            work_df = df.copy(deep=False)
            for idx, (metric_name, weighting_metric) in enumerate(wavgs):
                num_col = f"__zillion_wavg_num_{idx}"
                den_col = f"__zillion_wavg_den_{idx}"
                valid = df[metric_name].notna() & df[weighting_metric].notna()
                work_df[num_col] = df[metric_name].where(valid) * df[
                    weighting_metric
                ].where(valid)
                work_df[den_col] = df[weighting_metric].where(valid)
                # Keep simple mean on metric_name as C-speed fallback for zero-weight groups
                work_aggrs[metric_name] = "mean"
                work_aggrs[num_col] = "sum"
                work_aggrs[den_col] = "sum"
                wavg_helper_cols.append((metric_name, num_col, den_col))
        else:
            work_df = df

        drop_helper_cols = [
            col for _, num_col, den_col in wavg_helper_cols for col in (num_col, den_col)
        ]

        for level in range(rollup):
            if (level + 1) == len(dimensions):
                # Unnecessary to rollup at the most granular level
                break

            grouped = work_df.groupby(level=list(range(0, level + 1)))
            level_aggr = grouped.agg(work_aggrs, skipna=True)

            for metric_name, num_col, den_col in wavg_helper_cols:
                den = level_aggr[den_col]
                zero_mask = (den == 0) | den.isna()
                if zero_mask.any():
                    for _ in range(int(zero_mask.sum())):
                        self.add_warning(
                            f"ZeroDivisionError during wavg for field '{metric_name}', using simple mean instead"
                        )
                weighted = level_aggr[num_col] / den.where(~zero_mask)
                level_aggr[metric_name] = weighted.where(
                    ~zero_mask, level_aggr[metric_name]
                )

            if drop_helper_cols:
                level_aggr.drop(columns=drop_helper_cols, inplace=True)

            # for the remaining levels, set index cols to ROLLUP_INDEX_LABEL
            if level != (len(dimensions) - 1):
                new_index_dims = []
                for dim in dim_names[level + 1 :]:
                    level_aggr[dim] = ROLLUP_INDEX_LABEL
                    new_index_dims.append(dim)
                level_aggr = level_aggr.set_index(new_index_dims, append=True)

            level_aggrs.append(level_aggr)

        df = pd.concat(level_aggrs, sort=False, copy=False)

        # HACK: undo NaN placeholders
        df.rename(index={NAN_DIMENSION_VALUE_LABEL: np.NaN}, inplace=True)
        df.sort_index(inplace=True, na_position="first")
        return df

    def _apply_rollup(self, df, rollup, metrics, dimensions):
        """Apply a rollup to a result DataFrame. This is only allowed if
        dimensions are present in the report."""
        raiseifnot(dimensions, "Can not rollup without dimensions")
        aggrs = {}
        wavgs = []

        for metric in metrics.values():
            if metric.technical:
                # Skip rollups of technicals since they often dont make sense
                continue

            if metric.weighting_metric:
                wavgs.append((metric.name, metric.weighting_metric))

            aggr_func = PANDAS_ROLLUP_AGGR_TRANSLATION.get(
                metric.aggregation.lower(), metric.aggregation.lower()
            )
            aggrs[metric.name] = aggr_func

        totals = df.agg(aggrs, skipna=True)
        for metric_name, weighting_metric in wavgs:
            if df[metric_name].isna().any() and isinstance(
                metrics[metric_name], FormulaField
            ):
                self.add_warning(
                    f"NULL vals found during wavg for formula field '{metric_name}', ignoring NULL rows"
                )
            totals[metric_name] = self._wavg(df[metric_name], df[weighting_metric])

        if rollup == RollupTypes.ALL:
            rollup = len(dimensions)

        apply_totals = True
        if rollup != RollupTypes.TOTALS:
            df = self._get_multi_rollup_df(df, rollup, dimensions, aggrs, wavgs)
            if rollup != len(dimensions):
                apply_totals = False

        if apply_totals:
            totals_rollup_index = (
                (ROLLUP_INDEX_LABEL,) * len(dimensions)
                if len(dimensions) > 1
                else ROLLUP_INDEX_LABEL
            )
            with pd.option_context("mode.chained_assignment", None):
                df.loc[totals_rollup_index, :] = totals

        return df

    def _apply_technicals(self, df, technicals, rounding):
        """Apply technical computations on the DataFrame"""
        for metric, tech in technicals.items():
            tech.apply(df, metric, rounding=rounding)
        return df

    def _apply_limits(self, df, row_filters, limit, metrics, dimensions):
        """Apply row filters and limits to the DataFrame"""
        if row_filters and not df.empty:
            df = self._apply_row_filters(df, row_filters, metrics, dimensions)

        if limit and not (df.empty and df.index.empty):
            df = df.iloc[:limit]

        return df

    def _get_fields(self):
        """Returns a 2-item tuple of dimension and metric dicts"""
        dimensions = OrderedDict()
        metrics = OrderedDict()

        for qr in self.ds_query_results:
            for dim_name, dim in qr.query.dimensions.items():
                if dim_name in dimensions:
                    continue
                dimensions[dim_name] = dim

            for metric_name, metric in qr.query.metrics.items():
                if metric_name in metrics:
                    continue
                metrics[metric_name] = metric

        return dimensions, metrics

    def _get_field_names(self):
        """Get a list of field names in this combined result"""
        dims, metrics = self._get_fields()
        return list(dims.keys()) + list(metrics.keys())


class DirectCombinedResult(BaseCombinedResult):
    """Fast-path combined result that constructs the DataFrame directly from a
    single DataSourceQueryResult without an intermediate SQLite round-trip."""

    def get_conn(self):
        return None

    def get_cursor(self, conn):
        return None

    def create_table(self):
        pass

    def load_table(self):
        pass

    def clean_up(self):
        pass

    def _normalize_cell_value(self, value):
        if isinstance(value, decimal.Decimal):
            return float(value)
        if isinstance(value, datetime):
            return value.isoformat(" ")
        if hasattr(value, "isoformat") and not isinstance(value, str):
            return value.isoformat()
        return value

    def get_final_result(
        self,
        metrics,
        dimensions,
        row_filters,
        rollup,
        pivot,
        order_by,
        limit,
        limit_first,
    ):
        start = time.time()
        dimension_aliases = list(dimensions.keys())
        metric_names = list(metrics.keys())
        custom_sorts = [
            (dim.name, OrderByTypes.ASC)
            for dim in dimensions.values()
            if getattr(dim, "sorter", None)
        ]
        default_order_by = [(d, OrderByTypes.ASC) for d in dimension_aliases]
        if custom_sorts and not order_by:
            order_by = default_order_by

        technicals = {
            m.name: m.technical for m in metrics.values() if m.technical
        }
        rounding = {
            m.name: m.rounding for m in metrics.values() if m.rounding is not None
        }

        qr = self.ds_query_results[0]
        if not qr.data:
            if len(dimension_aliases) > 1:
                index = pd.MultiIndex.from_arrays(
                    [[] for _ in dimension_aliases], names=dimension_aliases
                )
            elif len(dimension_aliases) == 1:
                index = pd.Index([], name=dimension_aliases[0])
            else:
                index = None
            df = pd.DataFrame(columns=metric_names, index=index)
        else:
            col_names = list(qr.data[0].keys())
            rows = [
                [self._normalize_cell_value(v) for v in row.values()]
                for row in qr.data
            ]
            df = pd.DataFrame(rows, columns=col_names)
            selected_cols = dimension_aliases + metric_names
            df = df[selected_cols]
            if dimension_aliases:
                df = df.set_index(dimension_aliases)
                df = df.sort_index(
                    ascending=True,
                    key=lambda idx: idx.map(
                        lambda v: (0, 0) if pd.isna(v) else (1, v)
                    ),
                )

        df = self._postprocess_final_df(
            df,
            metrics,
            dimensions,
            row_filters,
            rollup,
            pivot,
            order_by,
            limit,
            limit_first,
            technicals,
            rounding,
        )
        if _debug_enabled():
            dbg(df)
        dbg("Final result took %.3fs" % (time.time() - start))
        return df


class SQLiteMemoryCombinedResult(BaseCombinedResult):
    """Combine query results in an in-memory SQLite database"""

    def get_conn(self):
        """Get a SQLite memory database connection"""
        return connect(":memory:")

    def get_cursor(self, conn):
        """Get a SQLite cursor from the connection"""
        conn.row_factory = Row
        return conn.cursor()

    def create_table(self):
        """Create a table in the SQLite database to store the combined result"""
        self._loaded_row_count = 0
        self._dims_index_created = False
        q_table = _quote_sqlite_ident(self.table_name)
        column_clauses = ['"row_hash" TEXT NOT NULL PRIMARY KEY']

        for field_name, field in self.ds_dimensions.items():
            type_str = str(to_sqlite_type(field.sa_type))
            clause = "%s %s DEFAULT NULL" % (_quote_sqlite_ident(field_name), type_str)
            column_clauses.append(clause)

        for field_name, field in self.ds_metrics.items():
            type_str = str(to_sqlite_type(field.sa_type))
            clause = "%s %s DEFAULT NULL" % (_quote_sqlite_ident(field_name), type_str)
            column_clauses.append(clause)

        create_sql = "CREATE TEMP TABLE %s (%s) WITHOUT ROWID" % (
            q_table,
            ", ".join(column_clauses),
        )
        if _debug_enabled():
            dbg(create_sql)

        self.cursor.execute(create_sql)
        self.conn.commit()

    def _build_insert_sql_template(self, columns):
        """Build the parameterized INSERT ... ON CONFLICT SQL statement once
        per query result."""
        q_table = _quote_sqlite_ident(self.table_name)
        q_cols = [_quote_sqlite_ident(c) for c in columns]
        placeholder = "(%s)" % (", ".join(["?"] * (1 + len(columns))))
        columns_clause = '"row_hash", ' + ", ".join(q_cols)

        sql = "INSERT INTO %s (%s) VALUES %s" % (
            q_table,
            columns_clause,
            placeholder,
        )

        primary_dims = set(self.primary_ds_dimensions)
        update_clauses = [
            "%s=excluded.%s" % (_quote_sqlite_ident(k), _quote_sqlite_ident(k))
            for k in columns
            if k not in primary_dims
        ]
        if update_clauses:
            sql += ' ON CONFLICT("row_hash") DO UPDATE SET ' + ", ".join(update_clauses)

        return sql

    def load_table(self):
        """Load the combined result table"""
        chunk_size = zillion_config["LOAD_TABLE_CHUNK_SIZE"]
        for qr in self.ds_query_results:
            if not qr.data:
                continue
            columns = list(qr.data[0].keys())
            insert_sql = self._build_insert_sql_template(columns)
            for rows in chunks(qr.data, chunk_size):
                values = self._prepare_bulk_insert_values(rows)
                self.cursor.executemany(insert_sql, values)
                self._loaded_row_count += len(values)
            self.conn.commit()

    def ifnull_clause(self, column_clause, ifnull_value):
        """Produce an ifnull clause specific to this database dialect"""
        return f"IFNULL({column_clause}, {ifnull_value})"

    def _field_select_clause(self, field, ifnull_clause=None):
        """Get a SQLite-safe select clause for a field, quoting non-formula
        column identifiers."""
        if isinstance(field, FormulaField):
            return field.get_final_select_clause(
                self.warehouse,
                adhoc_fms=self.adhoc_datasources,
                ifnull_clause=ifnull_clause,
            )
        q_name = _quote_sqlite_ident(field.name)
        if getattr(field, "ifnull", None) is not None and ifnull_clause is not None:
            return ifnull_clause(q_name, field.ifnull)
        return q_name

    def get_metric_clause(self, metric, has_formula_dims):
        """Get a select clause for a metric including aggregation"""
        aggr = metric.aggregation.lower()
        q_alias = _quote_sqlite_ident(metric.name)
        clause = self._field_select_clause(metric, ifnull_clause=self.ifnull_clause)

        if aggr == AggregationTypes.SUM:
            return "SUM(%s) as %s" % (clause, q_alias)
        if aggr == AggregationTypes.MEAN:
            if metric.weighting_metric:
                w_metrics = self.warehouse.get_metric(
                    metric.weighting_metric, adhoc_fms=self.adhoc_datasources
                )
                w_clause = self._field_select_clause(
                    w_metrics, ifnull_clause=self.ifnull_clause
                )
                # Mask weights to rows where the metric value is non-null so
                # NULL metric rows do not inflate the denominator. Keep
                # `1.0 * %s` unparenthesized around `clause` so SQLite does not
                # perform integer division inside formulas like `revenue/leads`.
                return (
                    "1.0 * SUM((1.0 * %s) * (%s)) / "
                    "NULLIF(SUM(CASE WHEN (%s) IS NOT NULL THEN (%s) END), 0) as %s"
                    % (clause, w_clause, clause, w_clause, q_alias)
                )
            else:
                return "AVG(1.0 * %s) as %s" % (clause, q_alias)
        if aggr == AggregationTypes.MIN:
            return "MIN(%s) as %s" % (clause, q_alias)
        if aggr == AggregationTypes.MAX:
            return "MAX(%s) as %s" % (clause, q_alias)
        if aggr in (AggregationTypes.COUNT, AggregationTypes.COUNT_DISTINCT):
            if has_formula_dims and aggr == AggregationTypes.COUNT_DISTINCT:
                self.add_warning(
                    f"COUNT DISTINCT metric {metric.name} may not aggregate correctly due to formula dimensions"
                )
            return "SUM(%s) as %s" % (clause, q_alias)

        raise AssertionError(f"Can not translate aggregation type: {aggr}")

    def get_final_result(
        self,
        metrics,
        dimensions,
        row_filters,
        rollup,
        pivot,
        order_by,
        limit,
        limit_first,
    ):
        """Get the final result from the combined result table"""
        start = time.time()
        columns = []
        dimension_aliases = []
        custom_sorts = []
        formula_dims = []
        default_order_by = []

        for dim in dimensions.values():
            if isinstance(dim, FormulaDimension):
                formula_dims.append(dim)
            columns.append(
                "%s as %s"
                % (
                    self._field_select_clause(dim),
                    _quote_sqlite_ident(dim.name),
                )
            )
            dimension_aliases.append(dim.name)
            if getattr(dim, "sorter", None):
                custom_sorts.append((dim.name, OrderByTypes.ASC))
            default_order_by.append((dim.name, OrderByTypes.ASC))

        if custom_sorts and not order_by:
            # We still need to do ordering even if no order_by was specified
            # if some of the dimensions use custom sorting.
            order_by = default_order_by

        technicals = {}
        rounding = {}
        added_metrics = set()
        only_weighted_metrics = set()

        for metric in metrics.values():
            if metric.technical:
                technicals[metric.name] = metric.technical
            if metric.rounding is not None:
                rounding[metric.name] = metric.rounding
            if metric.name not in added_metrics:
                columns.append(self.get_metric_clause(metric, formula_dims))
                added_metrics.add(metric.name)

            if metric.weighting_metric:
                weighting_metric = self.warehouse.get_metric(
                    metric.weighting_metric, adhoc_fms=self.adhoc_datasources
                )
                wm_name = weighting_metric.name
                if wm_name not in added_metrics:
                    columns.append(
                        self.get_metric_clause(weighting_metric, formula_dims)
                    )
                    added_metrics.add(wm_name)
                    if wm_name not in metrics:
                        only_weighted_metrics.add(wm_name)

        has_extra_dims = (
            bool(dimension_aliases)
            and len(self.ds_dimensions) != len(dimension_aliases)
        )
        if (
            has_extra_dims
            and not formula_dims
            and not self._dims_index_created
            and self._loaded_row_count > 1000
        ):
            index_sql = "CREATE INDEX idx_dims ON %s (%s)" % (
                _quote_sqlite_ident(self.table_name),
                ", ".join(_quote_sqlite_ident(d) for d in dimension_aliases),
            )
            if _debug_enabled():
                dbgsql(index_sql)
            self.cursor.execute(index_sql)
            self._dims_index_created = True

        sql = self._get_final_select_sql(columns, dimension_aliases, formula_dims)

        df = pd.read_sql(sql, self.conn, index_col=dimension_aliases or None)

        df = self._postprocess_final_df(
            df,
            metrics,
            dimensions,
            row_filters,
            rollup,
            pivot,
            order_by,
            limit,
            limit_first,
            technicals,
            rounding,
            only_weighted_metrics=only_weighted_metrics,
        )

        if _debug_enabled():
            dbg(df)
        dbg("Final result took %.3fs" % (time.time() - start))
        return df

    def clean_up(self):
        """Clean up the SQLite combined result table"""
        drop_sql = "DROP TABLE IF EXISTS %s" % _quote_sqlite_ident(self.table_name)
        self.cursor.execute(drop_sql)
        self.conn.commit()
        self.conn.close()

    def _select_all(self):
        """Helper to get all rows from the combined result table"""
        qr = self.cursor.execute(
            "SELECT * FROM %s" % _quote_sqlite_ident(self.table_name)
        )
        return [OrderedDict(row) for row in qr.fetchall()]

    def _get_final_select_sql(self, columns, dimension_aliases, formula_dims):
        """Create the final select SQL statement"""
        columns_clause = ", ".join(columns)
        order_clause = "1"
        group_by_clause = '"row_hash"'

        if dimension_aliases:
            has_extra_dims = len(self.ds_dimensions) != len(dimension_aliases)
            q_dims = [_quote_sqlite_ident(d) for d in dimension_aliases]
            order_clause = ", ".join(["%s ASC" % d for d in q_dims])
            if formula_dims or has_extra_dims:
                # Formula dims can change the grouping at the combined query
                # level so we need to explicitly group by requested dimensions
                # instead of the row hash which could be more granular.
                group_by_clause = ", ".join(q_dims)

        sql = "SELECT %s FROM %s GROUP BY %s ORDER BY %s" % (
            columns_clause,
            _quote_sqlite_ident(self.table_name),
            group_by_clause,
            order_clause,
        )
        if _debug_enabled():
            dbg("\n" + sqlformat(sql))
        return sql

    def _prepare_bulk_insert_values(self, rows):
        """Prepare parameter tuples for bulk SQLite insertion."""
        values = []
        for row in rows:
            row_values = [self._get_row_hash(row)]
            for value in row.values():
                if isinstance(value, decimal.Decimal):
                    value = float(value)
                row_values.append(value)
            values.append(row_values)
        return values

    def _get_bulk_insert_sql(self, rows):
        """Get a bulk SQL statement and parameter list to insert rows into the
        combined result table."""
        columns = list(rows[0].keys())
        return (
            self._build_insert_sql_template(columns),
            self._prepare_bulk_insert_values(rows),
        )


class Report(ExecutionStateMixin):
    """Build a report against a warehouse. On init DataSource queries are built,
    but nothing is executed.

    **Parameters:**

    * **warehouse** - (*Warehouse*) A zillion warehouse object to run the report
    against
    * **metrics** - (*list, optional*) A list of metric names, or dicts in the
    case of AdHocMetrics. These will be the measures of your report, or the
    statistics you are interested in computing at the given dimension grain.
    * **dimensions** - (*list, optional*) A list of dimension names to control
    the grain of the report. You can think of dimensions similarly to the "group
    by" in a SQL query.
    * **criteria** - (*list, optional*) A list of criteria to be applied when
    querying. Each criteria in the list is represented by a 3-item list or
    tuple. See `core.CRITERIA_OPERATIONS` for all supported
    operations. Note that some operations, such as "like", have varying
    behavior by datasource dialect. Some examples:
        * ["field_a", ">", 1]
        * ["field_b", "=", "2020-04-01"]
        * ["field_c", "like", "%example%"]
        * ["field_d", "in", ["a", "b", "c"]]

    * **row_filters** - (*list, optional*) A list of criteria to apply at the
    final step (combined query layer) to filter which rows get returned. The
    format here is the same as for the criteria arg, though the operations are
    limited to the values of `core.ROW_FILTER_OPERATIONS`.
    * **rollup** - (*str or int, optional*) Controls how metrics are rolled up
    / aggregated by dimension depth. If not passed no rollup will be
    computed. If the special value "totals" is passed, only a final tally
    rollup row will be added. If an int, then it controls the maximum depth to
    roll up the data, starting from the most granular (last) dimension of the
    report. Note that the rollup=3 case is like adding a totals row to the
    "=2" case, as a totals row is a rollup of all dimension levels. Setting
    rollup=len(dims) is equivalent to rollup="all". For example, if you ran a
    report with dimensions ["a", "b", "c"]:
        * **rollup="totals"** - adds a single, final rollup row
        * **rollup="all"** - rolls up all dimension levels
        * **rollup=1** - rolls up the first dimension only
        * **rollup=2** - rolls up the first two dimensions
        * **rollup=3** - rolls up all three dimensions
        * Any other non-None value would raise an error

    * **pivot** - (*list, optional*) A list of dimensions to pivot to columns
    * **order_by** - (*list, optional*) A list of (field, asc/desc) tuples that
    control the ordering of the returned result
    * **limit** - (*int, optional*) A limit on the number of rows returned
    * **limit_first** - (*bool, optional*) Whether to apply limits before
    rollups/ordering
    * **adhoc_datasources** - (*list, optional*) A list of FieldManagers
    specific to this report
    * **allow_partial** - (*boolean, optional*) Allow reports where only some
    metrics can meet the requested grain.
    * **disabled_tables** - (*list, optional*) A list of table names to disable
    for this report.
    * **report_depth** - (*int, optional*) The depth of subreport recursion
    we are currently in. This is used to prevent infinite recursion when
    building subreports.

    **Notes:**

    The order_by and limit functionality is only applied on the final/combined
    result, NOT in your DataSource queries. In most cases when you are dealing
    with DataSource tables that are of a decent size you will want to make sure
    to include criteria that limit the scope of your query and/or take advantage
    of underlying table indexing. If you were to use order_by or limit without
    any criteria or dimensions, you would effectively select all rows from the
    underlying datasource table into memory (or at least try to).

    """

    def __init__(
        self,
        warehouse,
        metrics=None,
        dimensions=None,
        criteria=None,
        row_filters=None,
        rollup=None,
        pivot=None,
        order_by=None,
        limit=None,
        limit_first=False,
        adhoc_datasources=None,
        allow_partial=False,
        disabled_tables=None,
        report_depth=1,
    ):
        start = time.time()

        raiseif(
            report_depth > MAX_REPORT_DEPTH,
            f"Max sub-report depth exceeded ({MAX_REPORT_DEPTH})",
        )
        self.report_depth = report_depth

        self.spec_id = None
        self.meta = None
        self.uuid = uuid.uuid1()
        self.warehouse = warehouse

        self.allow_partial = allow_partial
        self.disabled_tables = disabled_tables or []
        self.is_partial = False
        self.unsupported_grain_metrics = {}

        if adhoc_datasources:
            self.warehouse.run_integrity_checks(adhoc_datasources=adhoc_datasources)

        self._requested_metrics = metrics
        self._requested_dimensions = dimensions
        self._requested_criteria = criteria

        self.metrics = self._get_fields_dict(
            metrics, FieldTypes.METRIC, adhoc_datasources=adhoc_datasources
        )
        self.dimensions = self._get_fields_dict(
            dimensions, FieldTypes.DIMENSION, adhoc_datasources=adhoc_datasources
        )

        raiseifnot(
            self.metrics or self.dimensions,
            "One of metrics or dimensions must be specified for Report",
        )

        criteria = self._process_subreports(
            criteria, adhoc_datasources=adhoc_datasources
        )

        self.criteria = self._populate_criteria_fields(
            criteria or [], adhoc_datasources=adhoc_datasources
        )
        self.row_filters = row_filters or []

        self.rollup = None
        if rollup is not None:
            raiseifnot(dimensions, "Must specify dimensions in order to use rollup")
            if rollup not in RollupTypes:
                raiseifnot(
                    is_int(rollup) and (0 < int(rollup) <= len(dimensions)),
                    "Invalid rollup value: %s" % rollup,
                )
                self.rollup = int(rollup)
            else:
                self.rollup = rollup

        self.pivot = pivot or []
        if pivot:
            raiseifnot(
                set(self.pivot).issubset(set(self.dimensions)),
                "Pivot fields must be a subset of dimensions",
            )

        # TODO: apply order_by and limits at the datasource level
        # when possible.

        self.order_by = order_by or []
        if order_by:
            self._check_order_by(self.order_by)

        self.limit = limit or None
        if self.limit is not None:
            raiseifnot(
                isinstance(self.limit, int) and self.limit > 0,
                "Limit must be an integer > 0",
            )
        self.limit_first = limit_first

        self.adhoc_datasources = adhoc_datasources or []

        self.ds_metrics = OrderedDict()
        self.ds_dimensions = OrderedDict()

        for metric in self.metrics.values():
            self._add_ds_fields(metric)

        for dim in self.dimensions.values():
            self._add_ds_fields(dim)

        self._check_required_grain()
        self.queries = self._build_ds_queries(
            allow_partial=allow_partial, disabled_tables=disabled_tables
        )
        self.combined_query = None
        self.result = None

        super().__init__()
        self._set_state(ExecutionState.READY)
        dbg("Report init took %.3fs" % (time.time() - start))

    def get_params(self):
        """Get a dict of params used to create the Report"""
        used_datasources = list({q.get_datasource_name() for q in self.queries})
        datasources = [ds.get_params() for ds in self.warehouse.datasources]
        return dict(
            kwargs=dict(
                metrics=self._requested_metrics,
                dimensions=self._requested_dimensions,
                criteria=self._requested_criteria,
                row_filters=self.row_filters,
                rollup=self.rollup,
                pivot=self.pivot,
                order_by=self.order_by,
                limit=self.limit,
                limit_first=self.limit_first,
                allow_partial=self.allow_partial,
            ),
            datasources=datasources,
            used_datasources=used_datasources,
        )

    def get_json(self):
        """Get a JSON representation of the Report params"""
        return json.dumps(self.get_params())

    def save(self, meta=None):
        """Save the report spec and return the saved spec ID

        **Parameters:**

        * **meta** - (*object, optional*) A metadata object to be
        serialized as JSON and stored with the report

        **Returns:**

        (*int*) - The ID of the saved ReportSpec

        """
        raiseifnot(
            self.warehouse.id,
            "The Warehouse must be saved before ReportSpecs can be saved",
        )
        conn = zillion_engine.connect()
        try:
            result = conn.execute(
                ReportSpecs.insert(),
                warehouse_id=self.warehouse.id,
                params=self.get_json(),
                meta=json.dumps(meta),
            )
            spec_id = result.inserted_primary_key[0]
            raiseifnot(spec_id, "No report spec ID found")
        finally:
            conn.close()
        self.spec_id = spec_id
        self.meta = meta
        return spec_id

    def execute(self):
        """Execute the datasource queries, combine the results, and do the final
        result selection. Save the ReportResult on the result attribute"""
        start = time.time()

        self._set_state(ExecutionState.QUERYING, assert_ready=True)

        try:
            query_results = self._execute_ds_queries(self.queries)
            summaries = [x.summary for x in query_results]

            self._raise_if_killed()

            used_metrics = self.metrics
            if self.is_partial:
                used_metrics = OrderedDict()
                for metric_name, metric in self.metrics.items():
                    if metric_name in self.unsupported_grain_metrics:
                        dbg(f"skipping {metric_name} due to unsupported grain")
                        continue
                    metric_raw_fields = metric.get_all_raw_fields(
                        self.warehouse, adhoc_fms=self.adhoc_datasources
                    )
                    if metric_raw_fields & self.unsupported_grain_metrics.keys():
                        dbg(
                            f"skipping {metric_name} due to unsupported formula/weighting metric grain"
                        )
                        continue
                    used_metrics[metric_name] = metric

            cr = self._create_combined_result(query_results, used_metrics=used_metrics)

            try:
                self._raise_if_killed()
                final_result = cr.get_final_result(
                    used_metrics,
                    self.dimensions,
                    self.row_filters,
                    self.rollup,
                    self.pivot,
                    self.order_by,
                    self.limit,
                    self.limit_first,
                )
                diff = time.time() - start
                self.result = ReportResult(
                    final_result,
                    diff,
                    summaries,
                    used_metrics,
                    self.dimensions,
                    self.rollup,
                    unsupported_grain_metrics=self.unsupported_grain_metrics,
                    warnings=cr.warnings.copy(),
                )
                return self.result
            finally:
                cr.clean_up()
        finally:
            self._set_state(
                ExecutionState.READY, raise_if_killed=True, set_if_killed=True
            )

    def kill(self, soft=False, raise_if_failed=False):
        """Kill a running report

        **Parameters:**

        * **soft** - (*bool, optional*) If true, set the report state to killed
        without attempting to kill any running datasource queries.
        * **raise_if_failed** - (*bool, optional*) If true, raise
        FailedKillException if any exceptions occurred when trying to kill
        datasource queries. Otherwise a warning will be emitted.

        """
        dbg("killing report %s" % self.uuid)

        with self._get_lock():
            if self._ready:
                warn("kill called on report that isn't running")
                return

            if self._killed:
                warn("kill called on report already being killed")
                return

            if soft:
                self._set_state(ExecutionState.KILLED)
                return

            querying = self._querying  # grab state before changing it
            self._set_state(ExecutionState.KILLED)

            if querying:
                dbg("attempting kill on %d report queries" % len(self.queries))
                exceptions = []

                for query in self.queries:
                    try:
                        query.kill()
                    except Exception as e:
                        setattr(e, "query", query)
                        exceptions.append(e)

                if exceptions:
                    if raise_if_failed:
                        raise FailedKillException(exceptions)
                    warn("failed to kill some queries: %s" % exceptions)

    def get_grain(self):
        """Get the grain of this report, which accounts for dimension fields
        required in the requested dimensions, criteria, and formula-based
        fields."""
        if not (self.ds_dimensions or self.criteria):
            return None
        grain = set()
        if self.ds_dimensions:
            grain = grain | self.ds_dimensions.keys()
        if self.criteria:
            grain = grain | {x[0].name for x in self.criteria}
        return grain

    def get_dimension_grain(self):
        """Get the portion of the grain specific to request dimensions"""
        if not self.dimensions:
            return None
        return set(self.dimensions.keys())

    def _get_fields_dict(self, names, field_type, adhoc_datasources=None):
        """Get a dict mapping of field names to Field objects

        **Parameters:**

        * **names** - (*list*) A list of field names
        * **field_type** - (*str*) The FieldType
        * **adhoc_datasources** - (*list, optional*) A list of FieldManagers

        **Returns:**

        (*dict*) - A mapping of field names to Field objects

        """
        d = OrderedDict()
        for name in names or []:
            if field_type == FieldTypes.METRIC:
                field = self.warehouse.get_metric(name, adhoc_fms=adhoc_datasources)
            elif field_type == FieldTypes.DIMENSION:
                field = self.warehouse.get_dimension(name, adhoc_fms=adhoc_datasources)
            else:
                raise ZillionException("Invalid field type: %s" % field_type)
            d[field.name] = field
        return d

    def _populate_criteria_fields(self, criteria, adhoc_datasources=None):
        """Given the requested criteria, replace the field name references with
        the corresponding Field objects."""
        field_names = [row[0] for row in criteria]
        fields_dict = self._get_fields_dict(
            field_names, FieldTypes.DIMENSION, adhoc_datasources=adhoc_datasources
        )
        final_criteria = []
        for row in criteria:
            row = list(row)
            field = fields_dict[row[0]]  # Replace field name with field object
            if isinstance(field, FormulaField):
                raise ReportException(
                    "FormulaFields are not allowed in criteria: %s" % field.name
                )
            row[0] = field
            final_criteria.append(row)
        return final_criteria

    def _process_subreports(self, criteria, adhoc_datasources=None):
        """Process subreports in requested criteria and return an updated criteria object"""

        if not criteria:
            return criteria

        final_criteria = []
        for row in criteria:
            field, op, value = row
            if op not in ["in report", "not in report"]:
                final_criteria.append(row)
                continue

            if is_int(value):
                # The value is assumed to be a report spec ID
                report = self.load(
                    self.warehouse,
                    value,
                    adhoc_datasources=adhoc_datasources,
                    report_depth=self.report_depth + 1,
                )
            elif isinstance(value, dict):
                # The value is assumed to be a dict of report params
                report = Report(
                    self.warehouse,
                    **value,
                    adhoc_datasources=adhoc_datasources,
                    report_depth=self.report_depth + 1,
                )
            else:
                raise ReportException(f"Invalid {op} criteria value: {value}")

            if field not in (report.get_dimension_grain() or set()):
                raise ReportException(
                    f"Invalid subreport, missing required dimension: {field}"
                )

            res = report.execute()

            # The field is a dimension so it will be part of the index
            values = res.non_rollup_rows.index.unique(field).tolist()
            dbg(f"Subreport has {len(values)} values for {field}")
            if op == "in report":
                final_criteria.append([field, "in", values])
            else:
                final_criteria.append([field, "not in", values])

        return final_criteria

    def _check_order_by(self, order_by):
        """Validate the format of the order_by specification"""
        raiseifnot(
            isinstance(order_by, (tuple, list)), "order_by must be a tuple or list"
        )
        fields = set()
        for row in order_by:
            raiseifnot(
                len(row) == 2,
                "order_by must be an iterable of (field, order type) pairs",
            )
            field, ob_type = row
            raiseifnot(ob_type in OrderByTypes, "Invalid order_by type: %s" % ob_type)
            fields.add(field)

        raiseifnot(
            fields.issubset(set(self.dimensions) | set(self.metrics)),
            "Order by fields must be a subset of Report fields",
        )

    def _add_ds_fields(self, field):
        """Add all datasource fields that are part of this field. This will add
        to either the ds_metrics or ds_dimensions attributes.

        **Parameters:**

        * **field** - (*Field*) A Field object to analyze

        """
        raw_fields = field.get_all_raw_fields(
            self.warehouse, adhoc_fms=self.adhoc_datasources
        )

        for raw_field in raw_fields:
            if raw_field == field.name:
                if field.field_type == FieldTypes.METRIC:
                    self.ds_metrics[raw_field] = field
                elif field.field_type == FieldTypes.DIMENSION:
                    self.ds_dimensions[raw_field] = field
                else:
                    raise ZillionException("Invalid field_type: %s" % field.field_type)
                continue

            if self.warehouse.has_metric(raw_field, adhoc_fms=self.adhoc_datasources):
                self.ds_metrics[raw_field] = self.warehouse.get_metric(
                    raw_field, adhoc_fms=self.adhoc_datasources
                )
            elif self.warehouse.has_dimension(
                raw_field, adhoc_fms=self.adhoc_datasources
            ):
                self.ds_dimensions[raw_field] = self.warehouse.get_dimension(
                    raw_field, adhoc_fms=self.adhoc_datasources
                )
            else:
                raise ZillionException(
                    "Could not find field %s in warehouse" % raw_field
                )

    def _get_query_label(self, query_label):
        """Get a standardized label for the report query"""
        return "Report: %s | Query: %s" % (str(self.uuid), query_label)

    def _execute_ds_queries_sequential(self, queries):
        """Execute all DataSource queries in sequential order

        **Parameters:**

        * **queries** - (*list*) A list of DataSourceQuery objects

        **Returns:**

        (*list*) - A list of query execution results

        """
        results = []
        timeout = zillion_config["DATASOURCE_QUERY_TIMEOUT"]
        for i, query in enumerate(queries):
            self._raise_if_killed()
            label = self._get_query_label("%s / %s" % (i + 1, len(queries)))
            result = query.execute(timeout=timeout, label=label)
            results.append(result)
        return results

    def _execute_ds_queries_multithread(self, queries):
        """Execute all DataSource queries in a ThreadPoolExecutor

        **Parameters:**

        * **queries** - (*list*) A list of DataSourceQuery objects

        **Returns:**

        (*list*) - A list of query execution results in query order

        """
        if not queries:
            return []

        finished = {}
        timeout = zillion_config["DATASOURCE_QUERY_TIMEOUT"]
        config_workers = zillion_config.get("DATASOURCE_QUERY_WORKERS", None)
        workers = (
            min(int(config_workers), len(queries))
            if config_workers
            else len(queries)
        )

        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures_map = {}
            for i, query in enumerate(queries):
                label = self._get_query_label("%s / %s" % (i + 1, len(queries)))
                future = executor.submit(query.execute, timeout=timeout, label=label)
                futures_map[future] = (i, query)

            try:
                for future in as_completed(futures_map):
                    idx, query = futures_map[future]
                    finished[idx] = future.result()
            except Exception:
                # Cancel queued futures and kill running sibling queries so the
                # executor does not block waiting for slow peers to finish.
                for other_future, (_, other_query) in futures_map.items():
                    if other_future.done():
                        continue
                    if not other_future.cancel():
                        try:
                            other_query.kill()
                        except Exception as kill_exc:
                            warn(
                                "Failed to kill sibling query after error: %s"
                                % kill_exc
                            )
                raise

        return [finished[i] for i in range(len(queries))]

    def _execute_ds_queries(self, queries):
        """Execute a set of DataSource queries. The DATASOURCE_QUERY_MODE config
        var will control the execution mode.

        **Parameters:**

        * **queries** - (*list*) A list of DataSourceQuery objects

        **Returns:**

        (*list*) - A list of query execution results

        """
        mode = zillion_config["DATASOURCE_QUERY_MODE"]
        dbg("Executing %s datasource queries in %s mode" % (len(queries), mode))
        start = time.time()
        if mode == DataSourceQueryModes.SEQUENTIAL:
            return self._execute_ds_queries_sequential(queries)
        if mode == DataSourceQueryModes.MULTITHREAD:
            return self._execute_ds_queries_multithread(queries)
        dbg("DataSource queries took %.3fs" % (time.time() - start))
        raise ZillionException("Invalid DATASOURCE_QUERY_MODE: %s" % mode)

    def _check_required_grain(self):
        """Check that the dimension grain requirements are met for requested
        fields"""
        grain = self.get_dimension_grain() or set()
        grain_errors = []

        for metric in self.metrics.values():
            if metric.required_grain:
                if not set(metric.required_grain).issubset(grain):
                    grain_errors.append(
                        "Grain %s is not a superset of required_grain %s for metric: %s"
                        % (grain, metric.required_grain, metric.name)
                    )

        for metric in self.ds_metrics.values():
            if metric.required_grain:
                if not set(metric.required_grain).issubset(grain):
                    grain_errors.append(
                        "Grain %s is not a superset of required_grain %s for metric: %s"
                        % (grain, metric.required_grain, metric.name)
                    )

        if grain_errors:
            raise UnsupportedGrainException(grain_errors)

    def _build_ds_queries(self, allow_partial=False, disabled_tables=None):
        """Build all datasource-level queries needed for this report"""
        grain = self.get_grain()
        dim_grain = self.get_dimension_grain()
        grain_errors = []
        queries = []

        def metric_covered_in_queries(metric):
            for query in queries:
                if query.covers_metric(metric):
                    query.add_metric(metric, adhoc_fms=self.adhoc_datasources)
                    return query
            return False

        for metric_name, metric in self.ds_metrics.items():
            existing_query = metric_covered_in_queries(metric_name)
            if existing_query:
                dbg("Metric %s is covered by existing query" % metric_name)
                continue

            try:
                table_set = self.warehouse.get_metric_table_set(
                    metric_name,
                    grain,
                    dimension_grain=dim_grain,
                    criteria=self.criteria,
                    adhoc_datasources=self.adhoc_datasources,
                    disabled_tables=disabled_tables,
                )
            except UnsupportedGrainException as e:
                # Gather all grain errors to be raised in one exception
                grain_errors.append(str(e))
                self.unsupported_grain_metrics[metric_name] = str(e)
                continue

            query = DataSourceQuery(
                self.warehouse,
                {metric.name: metric},
                self.ds_dimensions,
                self.criteria,
                table_set,
            )
            queries.append(query)

        if grain_errors:
            if allow_partial and queries:
                warn(
                    f"Running partial report for {len(queries)}/{len(self.ds_metrics)} metrics"
                )
                self.is_partial = True
            else:
                raise UnsupportedGrainException(grain_errors)

        if not self.ds_metrics:
            dbg("No metrics requested, getting dimension table sets")
            table_set = self.warehouse.get_dimension_table_set(
                grain,
                dimension_grain=dim_grain,
                criteria=self.criteria,
                adhoc_datasources=self.adhoc_datasources,
                disabled_tables=disabled_tables,
            )
            query = DataSourceQuery(
                self.warehouse, None, self.ds_dimensions, self.criteria, table_set
            )
            queries.append(query)

        if _debug_enabled():
            for query in queries:
                dbgsql(sqla_compile(query.select))

        return queries

    def _can_use_direct_combined_result(self, ds_query_results, used_metrics):
        """Return True when a single-query result can bypass the SQLite
        combined-result table without changing semantics."""
        if len(ds_query_results) != 1:
            return False
        if any(isinstance(dim, FormulaDimension) for dim in self.dimensions.values()):
            return False
        if len(self.ds_dimensions) != len(self.dimensions) or set(
            self.ds_dimensions.keys()
        ) != set(self.dimensions.keys()):
            return False
        if any(isinstance(m, FormulaField) for m in used_metrics.values()):
            return False
        if any(getattr(m, "weighting_metric", None) for m in used_metrics.values()):
            return False
        if any(getattr(m, "ifnull", None) is not None for m in used_metrics.values()):
            return False
        if not self.dimensions and len(ds_query_results[0].data) > 1:
            return False
        return True

    def _create_combined_result(self, ds_query_results, used_metrics=None):
        """Create a single combined result from the datasource query results

        **Parameters:**

        * **ds_query_results** - (*list*) A list of DataSourceQueryResult
        objects
        * **used_metrics** - (*OrderedDict, optional*) Metrics included in the
        final report result

        """
        start = time.time()
        target_metrics = used_metrics if used_metrics is not None else self.metrics
        if self._can_use_direct_combined_result(ds_query_results, target_metrics):
            result = DirectCombinedResult(
                self.warehouse,
                ds_query_results,
                list(self.ds_dimensions.keys()),
                adhoc_datasources=self.adhoc_datasources,
            )
        else:
            result = SQLiteMemoryCombinedResult(
                self.warehouse,
                ds_query_results,
                list(self.ds_dimensions.keys()),
                adhoc_datasources=self.adhoc_datasources,
            )
        dbg("Combined result took %.3fs" % (time.time() - start))
        return result

    @classmethod
    def from_params(cls, warehouse, params, adhoc_datasources=None, report_depth=1):
        """Build a report from a set of report params

        **Parameters:**

        * **warehouse** - (*Warehouse*) A zillion warehouse object
        * **params** - (*dict*) A dict of Report params
        * **adhoc_datasources** - (*list, optional*) A list of FieldManagers
        * **report_depth** - (*int, optional*) The depth of the subreport,
        used internally to prevent too much recursion.

        """
        used_dses = set(params.get("used_datasources", []))
        wh_dses = warehouse.datasource_names
        all_dses = set(wh_dses) | {x.name for x in (adhoc_datasources or [])}
        if not used_dses.issubset(all_dses):
            raise ReportException(
                "Report requires datasources that are not present: %s Found: %s"
                % (used_dses - all_dses, all_dses)
            )
        return Report(
            warehouse,
            **params["kwargs"],
            adhoc_datasources=adhoc_datasources,
            report_depth=report_depth,
        )

    @classmethod
    def load(cls, warehouse, spec_id, adhoc_datasources=None, report_depth=1):
        """Load a report from a spec ID

        **Parameters:**

        * **warehouse** - (*Warehouse*) A zillion warehouse object
        * **spec_id** - (*int*) A ReportSpec ID
        * **adhoc_datasources** - (*list, optional*) A list of FieldManagers
        * **report_depth** - (*int, optional*) The depth of the subreport,
        used internally to prevent too much recursion.

        """
        spec = cls._load_report_spec(warehouse, spec_id)
        if not spec:
            raise InvalidReportIdException(
                "Could not find report for spec id: %s" % spec_id
            )
        params = json.loads(spec["params"])
        meta = json.loads(spec["meta"]) if spec["meta"] else None
        result = cls.from_params(
            warehouse,
            params,
            adhoc_datasources=adhoc_datasources,
            report_depth=report_depth,
        )
        result.meta = meta
        return result

    @classmethod
    def load_warehouse_id_for_report(cls, spec_id):
        """Get the Warehouse ID for a particular report spec

        **Parameters:**

        * **spec_id** - (*int*) A ReportSpec ID

        **Returns:**

        (*dict*) - A Warehouse ID

        """
        s = sa.select([ReportSpecs.c.warehouse_id]).where(ReportSpecs.c.id == spec_id)
        conn = zillion_engine.connect()
        try:
            result = conn.execute(s)
            row = result.fetchone()
            if not row:
                return None
            return row["warehouse_id"]
        finally:
            conn.close()

    @classmethod
    def delete(cls, warehouse, spec_id):
        """Delete a saved report spec

        **Parameters:**

        * **spec_id** - (*int*) The ID of a ReportSpec to delete

        """
        s = ReportSpecs.delete().where(
            sa.and_(
                ReportSpecs.c.warehouse_id == warehouse.id, ReportSpecs.c.id == spec_id
            )
        )
        conn = zillion_engine.connect()
        try:
            conn.execute(s)
        finally:
            conn.close()

    @classmethod
    def _load_report_spec(cls, warehouse, spec_id):
        """Get a ReportSpec row from a ReportSpec ID. The report spec must
        exist within the context of the given warehouse.

        **Parameters:**

        * **warehouse** - (*Warehouse*) A zillion warehouse object
        * **spec_id** - (*int*) The ID of the ReportSpec to load

        **Returns:**

        (*dict*) - A ReportSpec row

        """
        raiseifnot(
            warehouse.id, "trying to load ReportSpec for unspecified Warehouse ID"
        )
        s = sa.select(ReportSpecs.c).where(
            sa.and_(
                ReportSpecs.c.warehouse_id == warehouse.id, ReportSpecs.c.id == spec_id
            )
        )
        conn = zillion_engine.connect()
        try:
            result = conn.execute(s)
            row = result.fetchone()
            return row
        finally:
            conn.close()

    @classmethod
    def _load_params(cls, warehouse, spec_id):
        """Get Report params from a ReportSpec ID

        **Parameters:**

        * **warehouse** - (*Warehouse*) A zillion warehouse object
        * **spec_id** - (*int*) The ID of the ReportSpec to load params for

        **Returns:**

        (*dict*) - A dict of Report params

        """
        spec = cls._load_report_spec(warehouse, spec_id)
        if not spec:
            raise InvalidReportIdException(
                "Could not find report for spec id: %s" % spec_id
            )
        return json.loads(spec["params"])


class ReportResult(PrintMixin):
    """Encapsulates a report result as well as some additional helpers and
    summary statistics.

    **Parameters:**

    * **df** - (*DataFrame*) The DataFrame containing the final report result
    * **duration** - (*float*) The report execution duration in seconds
    * **query_summaries** - (*list of DataSourceQuerySummary*) Summaries of the
    underyling query results.
    * **metrics** - (*OrderedDict*) A mapping of requested metrics to Metric objects
    * **dimensions** - (*OrderedDict*) A mapping of requested dimensions to Dimension
    objects
    * **rollup** - (*str or int*) See the Report docs for more details.
    * **unsupported_grain_metrics** - (*dict*) A dictionary mapping metric names to
    reasons why they could not meet the requested grain of the Report.

    """

    repr_attrs = ["rowcount", "duration", "is_partial", "query_summaries"]

    @initializer
    def __init__(
        self,
        df,
        duration,
        query_summaries,
        metrics,
        dimensions,
        rollup,
        unsupported_grain_metrics=None,
        warnings=None,
    ):
        raiseif(metrics and (not isinstance(metrics, OrderedDict)))
        raiseif(dimensions and (not isinstance(dimensions, OrderedDict)))
        self.duration = round(duration, 4)
        self.rowcount = len(df)
        self.is_partial = True if unsupported_grain_metrics else False

    @property
    def rollup_mask(self):
        """Get a mask of rows that contain the rollup marker"""
        mask = None
        index = self.df.index
        for i in range(index.nlevels):
            if mask is None:
                mask = index.isin([ROLLUP_INDEX_LABEL], i)
            else:
                mask = mask | index.isin([ROLLUP_INDEX_LABEL], i)
        return mask

    @property
    def rollup_rows(self):
        """Get the rows of the dataframe that are rollups"""
        return self.df.loc[self.rollup_mask]

    @property
    def non_rollup_rows(self):
        """Get the rows of the dataframe that are not rollups"""
        return self.df.loc[~self.rollup_mask]

    @property
    def display_name_map(self):
        """Get the map from default to display names"""
        name_map = {v.name: v.display_name or v.name for v in self.dimensions.values()}
        for column in self.df.columns:
            if column in self.metrics:
                field = self.metrics[column]
                name_map[column] = field.display_name or field.name
            else:
                # Some technicals add additional columns, this ensures they
                # use a reasonable display format instead of getting ignored.
                name_map[column] = default_field_display_name(column)
        return name_map

    @property
    def df_display(self):
        """Get the rows of the dataframe with data in display format. This
        includes replacing rollup markers with display values"""
        df = self.df.copy(deep=False)
        if self.rollup:
            df = df.rename(index={ROLLUP_INDEX_LABEL: ROLLUP_INDEX_DISPLAY_LABEL})
        if self.dimensions:
            df.index = df.index.set_names(
                [v.display_name or v.name for v in self.dimensions.values()]
            )
        return df.rename(columns=self.display_name_map)
