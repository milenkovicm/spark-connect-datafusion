# Spark Connect compatibility gaps

Generated 2026-11-12T21:37:30 with pyspark 4.3.0 (Python 3.14.10).

## Summary by area

| Area | Passed | Failed | Pass rate |
| --- | ---: | ---: | ---: |
| aggregation | 48 | 24 | 67% |
| catalog | 16 | 7 | 70% |
| dataframe | 44 | 14 | 76% |
| errors | 5 | 19 | 21% |
| functions | 337 | 175 | 66% |
| io | 14 | 16 | 47% |
| joins | 16 | 7 | 70% |
| na_stat | 12 | 4 | 75% |
| session | 19 | 4 | 83% |
| show | 10 | 1 | 91% |
| sql | 45 | 29 | 61% |
| unsupported | 11 | 0 | 100% |
| **total** | **577** | **300** | **66%** |

## Top root causes (errors raised by the server)

| Failures | Error |
| ---: | --- |
| 122 | `AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `?` on search path [`?`.`?`, `?`.`?`].` |
| 10 | `PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow.` |
| 6 | `SparkRuntimeException: TableFunctionImpl::call is not implemented. Implement TableFunctionImpl::call_with_args instead.` |
| 3 | `AnalysisException: Execution error: Function '?' user-defined coercion failed with: Internal error: Expected a Map type, got List(Int32).` |
| 3 | `AnalysisException: Function '?' expects N arguments but received N. No function matches the given name and argument types '?'. You might need to add explicit type casts.` |
| 2 | `Failed: DID NOT RAISE ArithmeticException` |
| 2 | `SparkRuntimeException: Divide by zero error` |
| 2 | `AnalysisException: There is no built-in encoding named '?', currently supported encodings are: base64, base64pad, hex` |
| 2 | `AnalysisException: The function '?' expected zero argument but received N. No function matches the given name and argument types '?'. You might need to add explicit type casts.` |
| 2 | `AnalysisException: Cannot coerce arithmetic expression Utf8 + Int32 to valid types` |
| 2 | `AnalysisException: Failed to coerce arguments to satisfy a call to '?' function: coercion from Utf8, Int32 to the signature OneOf(Exact(Date32, Int8), Exact(Date32, Int16), Exact(` |
| 2 | `DateTimeException: Error parsing timestamp from '?' using format '?': input contains invalid characters` |
| 2 | `AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `?` cannot be resolved. Did you mean one of the following? [].` |
| 2 | `UnsupportedOperationException: monotonically_increasing_id` |
| 2 | `AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `?` cannot be found.` |
| 2 | `UnsupportedOperationException: lateral join` |
| 2 | `AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `?` cannot be resolved. Did you mean one of the following? [`?`].` |
| 1 | `IllegalArgumentException: invalid argument: grouping sets with grouping expressions` |
| 1 | `AnalysisException: The function '?' expected N arguments but received N. No function matches the given name and argument types '?'. You might need to add explicit type casts.` |
| 1 | `AnalysisException: expression is not a window function: coalesce(array_agg(t) FILTER (WHERE t IS NOT NULL), CAST(make_array() AS List(Int32)))` |
| 1 | `IndexError: index out of bounds` |
| 1 | `AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The view `?` cannot be found.` |
| 1 | `IllegalArgumentException: missing argument: create external table schema` |
| 1 | `AnalysisException: Schema contains qualified field name __dup_2."m[k]" and unqualified field name "m[k]" which would be ambiguous` |
| 1 | `UnsupportedOperationException: transpose` |
| 1 | `UnsupportedOperationException: checkpoint` |
| 1 | `IllegalArgumentException: invalid argument: found SELEC at N:N expected something else, '?', statement, or end of input` |
| 1 | `NumberFormatException: Can't cast value N to type Int32` |
| 1 | `Failed: DID NOT RAISE Exception` |
| 1 | `AnalysisException: Failed to coerce arguments to satisfy a call to '?' function: coercion from Int32, Utf8 to the signature OneOf(Exact(Date32, Utf8), Exact(Date64, Utf8), Exact(T` |

## Failures by category

- **missing function**: 123
- **wrong result**: 77
- **not implemented / unsupported**: 34
- **error**: 27
- **type / schema mismatch**: 26
- **range()/table functions broken (DataFusion TableFunctionImpl API)**: 6
- **error condition missing**: 4
- **no error raised (Spark raises)**: 3

## Failures by area

### aggregation (24)

| Test | Category | Error |
| --- | --- | --- |
| `test_grouping_sets` | error | IllegalArgumentException: invalid argument: grouping sets with grouping expressions |
| `test_grouping_function` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `grouping_id` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'approx_count_distinct(c)'>-2]` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_aggregate_function[Column<'max_by(k, n)'>-b]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `max_by` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'min_by(c, n)'>-x]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `min_by` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'mode(c, False)'>-x]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `mode` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'percentile(n, 0.5, 1)'>-3.0]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `percentile` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'skewness(n)'>-0.0]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `skewness` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'kurtosis(n)'>--1.3]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `kurtosis` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'product(n)'>-120.0]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `product` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'regr_count(n, v)'>-4]` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_aggregate_function[Column<'listagg(c, ,)'>-x,y,x,x,y]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `listagg` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'histogram_numeric(n, 2)'>-None]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `histogram_numeric` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'hll_sketch_estimate(hll_sketch_agg(n))'>-5]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `hll_sketch_agg` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_aggregate_function[Column<'count_min_sketch(n, 0.5, 0.5, 1)'>-None]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `count_min_sketch` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_collect_list_in_group` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `sort_array` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_avg_decimal_type` | wrong result | AssertionError: AssertionError |
| `test_row_number` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_rank_dense_rank` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_rank_values` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_ntile_cume_dist` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_range_between` | wrong result | AssertionError: assert [1, 2, 3, 4] == [1, 1, 2, 2] |
| `test_nth_value` | type / schema mismatch | AnalysisException: The function 'nth_value' expected 2 arguments but received 3. No function matches the given name and argument types 'nth_value(Int32, Int32, Boolean)'. You might need to add explicit type casts. |
| `test_window_with_collect_list` | error | AnalysisException: expression is not a window function: coalesce(array_agg(t) FILTER (WHERE t IS NOT NULL), CAST(make_array() AS List(Int32))) |

### catalog (7)

| Test | Category | Error |
| --- | --- | --- |
| `test_list_tables` | wrong result | AssertionError: assert True is False |
| `test_list_columns` | error condition missing | AssertionError: assert None == 'the id' |
| `test_get_function` | error | IndexError: index out of bounds |
| `test_drop_temp_view` | error | AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The view `drop_me` cannot be found. |
| `test_create_table_api` | type / schema mismatch | IllegalArgumentException: missing argument: create external table schema |
| `test_cache_api` | wrong result | AssertionError: assert False is True |
| `test_table_in_other_database` | wrong result | AssertionError: assert [] == ['t'] |

### dataframe (14)

| Test | Category | Error |
| --- | --- | --- |
| `test_range_end` | range()/table functions broken (DataFusion TableFunctionImpl API) | SparkRuntimeException: TableFunctionImpl::call is not implemented. Implement TableFunctionImpl::call_with_args instead. |
| `test_range_start_end_step` | range()/table functions broken (DataFusion TableFunctionImpl API) | SparkRuntimeException: TableFunctionImpl::call is not implemented. Implement TableFunctionImpl::call_with_args instead. |
| `test_range_schema` | range()/table functions broken (DataFusion TableFunctionImpl API) | SparkRuntimeException: TableFunctionImpl::call is not implemented. Implement TableFunctionImpl::call_with_args instead. |
| `test_filter_variants` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `startswith` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_metadata_column` | wrong result | AssertionError: assert {} == {'comment': 'hello'} |
| `test_array_map_access` | type / schema mismatch | AnalysisException: Schema contains qualified field name __dup_2."m[k]" and unqualified field name "m[k]" which would be ambiguous |
| `test_intersect_except` | wrong result | AssertionError: assert [(1,), (1,), (3,)] == [(1,), (3,)] |
| `test_random_split` | wrong result | AssertionError: assert (517 + 482) == 1000 |
| `test_transpose` | not implemented / unsupported | UnsupportedOperationException: transpose |
| `test_explode_dataframe` | wrong result | AssertionError: assert 2 == 3 |
| `test_observe` | wrong result | AssertionError: assert {} == {'c': 2} |
| `test_local_checkpoint` | not implemented / unsupported | UnsupportedOperationException: checkpoint |
| `test_to_json` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_select_after_join_by_df_reference` | wrong result | AssertionError: assert [('b', 'b')] == [('a', 'b')] |

### errors (19)

| Test | Category | Error |
| --- | --- | --- |
| `test_unresolved_column` | wrong result | AssertionError: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `foo` cannot be resolved. Did you mean one of the following? [`a`]. |
| `test_unresolved_column_dataframe` | error condition missing | AssertionError: assert None == 'UNRESOLVED_COLUMN.WITH_SUGGESTION' |
| `test_unresolved_function` | missing function | AssertionError: [UNRESOLVED_ROUTINE] Cannot resolve routine `no_such_fn` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_table_not_found` | wrong result | AssertionError: [TABLE_OR_VIEW_NOT_FOUND] The table or view `no_such_table` cannot be found. |
| `test_parse_error` | error | IllegalArgumentException: invalid argument: found SELEC at 0:5 expected something else, ';', statement, or end of input |
| `test_wrong_arg_count` | type / schema mismatch | AssertionError: 'upper' does not support zero arguments. No function matches the given name and argument types 'upper()'. You might need to add explicit type casts. |
| `test_ansi_divide_by_zero` | no error raised (Spark raises) | Failed: DID NOT RAISE ArithmeticException |
| `test_ansi_int_divide_by_zero` | error | SparkRuntimeException: Divide by zero error |
| `test_ansi_mod_by_zero` | error | SparkRuntimeException: Divide by zero error |
| `test_ansi_overflow` | no error raised (Spark raises) | Failed: DID NOT RAISE ArithmeticException |
| `test_ansi_cast_invalid` | type / schema mismatch | AssertionError: Cannot cast string 'x' to value of Int32 type |
| `test_ansi_cast_overflow` | type / schema mismatch | NumberFormatException: Can't cast value 3000000000 to type Int32 |
| `test_ansi_array_index_out_of_bounds` | type / schema mismatch | AnalysisException: Execution error: Function 'map_extract' user-defined coercion failed with: Internal error: Expected a Map type, got List(Int32). |
| `test_ansi_map_key_missing` | no error raised (Spark raises) | Failed: DID NOT RAISE Exception |
| `test_non_ansi_mode_semantics` | type / schema mismatch | AnalysisException: Execution error: Function 'map_extract' user-defined coercion failed with: Internal error: Expected a Map type, got List(Int32). |
| `test_raise_error` | wrong result | AssertionError: Regex pattern did not match. |
| `test_ambiguous_reference` | error condition missing | AssertionError: assert None == 'AMBIGUOUS_REFERENCE' |
| `test_error_has_sqlstate` | error condition missing | AssertionError: assert None == '42703' |
| `test_message_parameters` | wrong result | AssertionError: assert 'objectName' in ((None or {})) |

### functions (175)

| Test | Category | Error |
| --- | --- | --- |
| `test_sql_function[string:trim(BOTH 'x' FROM 'xxaxx')]` | wrong result | AssertionError: assert '' == 'a' |
| `test_sql_function[string:trim(LEADING 'x' FROM 'xxa')]` | wrong result | AssertionError: assert '' == 'a' |
| `test_sql_function[string:locate('b', 'abcb')]` | wrong result | AssertionError: assert 0 == 2 |
| `test_sql_function[string:locate('b', 'abcb', 3)]` | type / schema mismatch | AnalysisException: Function 'strpos' expects 2 arguments but received 3. No function matches the given name and argument types 'strpos(Utf8, Utf8, Int32)'. You might need to add explicit type casts. |
| `test_sql_function[string:split('a,b,c', ',')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `split` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:split('aXbXc', 'X', 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `split` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:regexp_replace('100-200', '(\\\\d+)', 'num')]` | wrong result | AssertionError: assert 'num-200' == 'num-num' |
| `test_sql_function[string:regexp_extract('100-200', '(\\\\d+)-(\\\\d+)', 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `regexp_extract` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:regexp_extract_all('100-200', '(\\\\d+)', 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `regexp_extract_all` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:regexp_substr('abc123', '[0-9]+')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `regexp_substr` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:format_number(12345.6789, 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `format_number` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:decode(unhex('537061726B'), 'UTF-8')]` | error | AnalysisException: There is no built-in encoding named 'UTF-8', currently supported encodings are: base64, base64pad, hex |
| `test_sql_function[string:hash('Spark', array(123), 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `hash` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:startswith('abc', 'a')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `startswith` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:endswith('abc', 'c')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `endswith` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:decode(encode('abc', 'UTF-8'), 'UTF-8')]` | error | AnalysisException: There is no built-in encoding named 'UTF-8', currently supported encodings are: base64, base64pad, hex |
| `test_sql_function[string:cast(to_binary('abc', 'utf-8') AS STRING)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_binary` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:mask('AbCD123-@$#')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `mask` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:to_number('454', '999')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_number` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:to_char(454, '999')]` | error | AnalysisException: Failed to coerce arguments to satisfy a call to 'to_char' function: coercion from Int32, Utf8 to the signature OneOf(Exact(Date32, Utf8), Exact(Date64, Utf8), Exact(Time64(ns), Utf8), Exact(Time64(µs), Utf8), Exact(Time3 |
| `test_sql_function[string:quote('a''b')]` | wrong result | AssertionError: assert "'ab'" == "'a\\'b'" |
| `test_sql_function[string:collate('a', 'UTF8_LCASE') = 'A']` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `collate` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[string:randstr(5, 0) IS NOT NULL]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `randstr` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:typeof(1.0 / 3)]` | wrong result | AssertionError: assert 'double' == 'decimal(13,12)' |
| `test_sql_function[math:1.0 / 3]` | wrong result | AssertionError: assert 0.3333333333333333 == Decimal('0.333333333333') |
| `test_sql_function[math:ceil(1.234, 2)]` | type / schema mismatch | AnalysisException: Function 'ceil' expects 1 arguments but received 2. No function matches the given name and argument types 'ceil(Decimal128(4, 3), Int32)'. You might need to add explicit type casts. |
| `test_sql_function[math:bround(2.5D)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `bround` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:bround(3.5D)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `bround` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:log(e())]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `e` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:log1p(0)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `log1p` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:conv('100', 2, 10)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `conv` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:conv('-10', 16, -10)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `conv` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:~0]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `~` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:e()]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `e` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:try_add(2147483647, 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_add` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:try_subtract(-2147483648, 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_subtract` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:try_multiply(2147483647, 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_multiply` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:try_divide(1, 0)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_divide` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:try_mod(1, 0)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_mod` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:rand(0) BETWEEN 0 AND 1]` | type / schema mismatch | AnalysisException: The function 'random' expected zero argument but received 1. No function matches the given name and argument types 'random(Int32)'. You might need to add explicit type casts. |
| `test_sql_function[math:randn(0) IS NOT NULL]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `randn` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[math:uniform(0, 10, 0) BETWEEN 0 AND 10]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `uniform` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[conditional:zeroifnull(NULL)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `zeroifnull` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[conditional:nullifzero(0)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `nullifzero` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[conditional:assert_true(true)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `assert_true` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[conditional:decode(2, 1, 'a', 2, 'b', 'z')]` | type / schema mismatch | AnalysisException: Function 'decode' expects 2 arguments but received 6. No function matches the given name and argument types 'decode(Int32, Int32, Utf8, Int32, Utf8, Utf8)'. You might need to add explicit type casts. |
| `test_sql_function[cast:cast(1e20D AS STRING)]` | wrong result | AssertionError: assert '1e20' == '1.0E20' |
| `test_sql_function[cast:cast(1e-5D AS STRING)]` | wrong result | AssertionError: assert '0.00001' == '1.0E-5' |
| `test_sql_function[cast:cast(array('a', NULL) AS STRING)]` | wrong result | AssertionError: assert '[a, ]' == '[a, null]' |
| `test_sql_function[cast:cast(map('a', 1) AS STRING)]` | not implemented / unsupported | SparkRuntimeException: This feature is not implemented: Unsupported CAST from Map("entries": non-null Struct("key": non-null Utf8, "value": Int32), unsorted) to Utf8 |
| `test_sql_function[cast:cast(named_struct('a', 1, 'b', 'x') AS STRING)]` | not implemented / unsupported | SparkRuntimeException: This feature is not implemented: Unsupported CAST from Struct("a": Int32, "b": Utf8) to Utf8 |
| `test_sql_function[cast:cast(TIMESTAMP_NTZ'2024-01-02 03:04:05.120' AS STRING)]` | wrong result | AssertionError: assert '2024-01-02T03:04:05.120' == '2024-01-02 03:04:05.12' |
| `test_sql_function[cast:cast(TIMESTAMP'2024-01-02 03:04:05' AS STRING)]` | wrong result | AssertionError: assert '2024-01-02T03:04:05Z' == '2024-01-02 03:04:05' |
| `test_sql_function[cast:cast(INTERVAL '1' DAY AS STRING)]` | wrong result | AssertionError: assert '1 days 0 hou...0.000000 secs' == "INTERVAL '1' DAY" |
| `test_sql_function[cast:'1' + 1]` | type / schema mismatch | AnalysisException: Cannot coerce arithmetic expression Utf8 + Int32 to valid types |
| `test_sql_function[cast:typeof('1' + 1)]` | type / schema mismatch | AnalysisException: Cannot coerce arithmetic expression Utf8 + Int32 to valid types |
| `test_sql_function[cast:'2' * '3']` | type / schema mismatch | AnalysisException: Cannot coerce arithmetic expression Utf8 * Utf8 to valid types |
| `test_sql_function[cast:cast(cast(1704067200 AS TIMESTAMP) AS STRING)]` | wrong result | AssertionError: assert '1970-01-01T00:28:24.067200Z' == '2024-01-01 00:00:00' |
| `test_sql_function[cast:cast(TIMESTAMP'2024-01-01 00:00:00' AS LONG)]` | wrong result | AssertionError: assert 1704067200000000 == 1704067200 |
| `test_sql_function[datetime:localtimestamp() IS NOT NULL]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `localtimestamp` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:current_timezone()]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `current_timezone` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:date_add('2024-01-31', 1)]` | type / schema mismatch | AnalysisException: Failed to coerce arguments to satisfy a call to 'date_add' function: coercion from Utf8, Int32 to the signature OneOf(Exact(Date32, Int8), Exact(Date32, Int16), Exact(Date32, Int32)) failed. No function matches the given |
| `test_sql_function[datetime:add_months('2024-01-31', 1)]` | type / schema mismatch | AnalysisException: Failed to coerce arguments to satisfy a call to 'add_months' function: coercion from Utf8, Int32 to the signature Exact(Date32, Int32) failed. No function matches the given name and argument types 'add_months(Utf8, Int32 |
| `test_sql_function[datetime:months_between('1997-02-28 10:30:00', '1996-10-30')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `months_between` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:last_day('2024-02-10')]` | type / schema mismatch | AnalysisException: Failed to coerce arguments to satisfy a call to 'last_day' function: coercion from Utf8 to the signature Exact(Date32) failed. No function matches the given name and argument types 'last_day(Utf8)'. You might need to add |
| `test_sql_function[datetime:next_day('2024-01-01', 'Mon')]` | type / schema mismatch | AnalysisException: Failed to coerce arguments to satisfy a call to 'next_day' function: coercion from Utf8, Utf8 to the signature Exact(Date32, Utf8) failed. No function matches the given name and argument types 'next_day(Utf8, Utf8)'. You |
| `test_sql_function[datetime:cast(date_trunc('HOUR', TIMESTAMP'2024-05-17 10:30:45') AS STRING)]` | wrong result | AssertionError: assert '2024-05-17T10:00:00Z' == '2024-05-17 10:00:00' |
| `test_sql_function[datetime:year(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `year` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:month(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `month` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:day(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `dayofmonth` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:dayofmonth(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `dayofmonth` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:dayofweek(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `dayofweek` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:dayofyear(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `dayofyear` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:weekofyear(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `weekofyear` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:quarter(DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `quarter` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:extract(YEAR FROM DATE'2024-05-17')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `extract` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:extract(SECOND FROM TIMESTAMP_NTZ'2024-05-17 10:30:45.5')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `extract` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:date_format(DATE'2024-05-17', 'yyyy/MM/dd')]` | wrong result | AssertionError: assert 'yyyy/MM/dd' == '2024/05/17' |
| `test_sql_function[datetime:date_format(TIMESTAMP_NTZ'2024-05-17 10:30:45', 'HH:mm')]` | wrong result | AssertionError: assert 'HH:mm' == '10:30' |
| `test_sql_function[datetime:date_format(DATE'2024-05-17', 'EEE, MMM d')]` | wrong result | AssertionError: assert 'EEE, MMM d' == 'Fri, May 17' |
| `test_sql_function[datetime:to_date('17/05/2024', 'dd/MM/yyyy')]` | error | DateTimeException: Error parsing timestamp from '17/05/2024' using format 'dd/MM/yyyy': input contains invalid characters |
| `test_sql_function[datetime:cast(to_timestamp('2024-05-17 10:30:45') AS STRING)]` | wrong result | AssertionError: assert '2024-05-17T10:30:45+01:00' == '2024-05-17 10:30:45' |
| `test_sql_function[datetime:cast(to_timestamp('17/05/2024 10:30', 'dd/MM/yyyy HH:mm') AS STRING)]` | error | DateTimeException: Error parsing timestamp from '17/05/2024 10:30' using format 'dd/MM/yyyy HH:mm': input contains invalid characters |
| `test_sql_function[datetime:to_timestamp_ntz('2024-05-17 10:30:45')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_timestamp_ntz` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:try_to_timestamp('garbage')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_to_timestamp` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:unix_timestamp('2024-01-01 00:00:00')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `unix_timestamp` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:to_unix_timestamp('2024-01-01', 'yyyy-MM-dd')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_unix_timestamp` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:from_unixtime(0)]` | not implemented / unsupported | UnsupportedOperationException: cast Timestamp(Second, None) to Spark data type |
| `test_sql_function[datetime:from_unixtime(0, 'yyyy')]` | not implemented / unsupported | UnsupportedOperationException: cast Timestamp(Second, Some("yyyy")) to Spark data type |
| `test_sql_function[datetime:cast(make_timestamp(2024, 1, 1, 1, 2, 3.5) AS STRING)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `make_timestamp` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:make_timestamp_ntz(2024, 1, 1, 1, 2, 3)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `make_timestamp_ntz` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:cast(timestamp_seconds(0) AS STRING)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `timestamp_seconds` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:cast(timestamp_millis(1000) AS STRING)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `timestamp_millis` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:date_from_unix_date(1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `date_from_unix_date` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:DATE'2024-01-01' + INTERVAL '1' DAY]` | type / schema mismatch | AnalysisException: Cannot coerce arithmetic expression Date32 + Duration(µs) to valid types |
| `test_sql_function[datetime:DATE'2024-01-03' - DATE'2024-01-01']` | wrong result | AssertionError: assert 2 == datetime.timedelta(days=2) |
| `test_sql_function[datetime:cast(TIMESTAMP'2024-01-01 00:00:00' + INTERVAL '90' MINUTE AS STRING)]` | wrong result | AssertionError: assert '2024-01-01T01:30:00Z' == '2024-01-01 01:30:00' |
| `test_sql_function[datetime:timestampadd(HOUR, 1, TIMESTAMP_NTZ'2024-01-01 00:00:00')]` | error | AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `HOUR` cannot be resolved. Did you mean one of the following? []. |
| `test_sql_function[datetime:timestampdiff(DAY, DATE'2024-01-01', DATE'2024-01-10')]` | error | AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `DAY` cannot be resolved. Did you mean one of the following? []. |
| `test_sql_function[datetime:cast(from_utc_timestamp('2016-08-31', 'Asia/Seoul') AS STRING)]` | wrong result | AssertionError: assert '2016-08-31T09:00:00' == '2016-08-31 09:00:00' |
| `test_sql_function[datetime:cast(to_utc_timestamp('2016-08-31', 'Asia/Seoul') AS STRING)]` | wrong result | AssertionError: assert '2016-08-30T15:00:00' == '2016-08-30 15:00:00' |
| `test_sql_function[datetime:make_interval(0, 0, 0, 1)]` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] month_day_nano_interval is not supported in conversion to Arrow. |
| `test_sql_function[datetime:cast(window(TIMESTAMP'2024-01-01 00:07:00', '5 minutes').start AS STRING)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `window` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[datetime:try_to_date('2024-02-30')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_to_date` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:size(NULL)]` | wrong result | AssertionError: assert -1 == None |
| `test_sql_function[collection:array_size(array(1, 2))]` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_sql_function[collection:array_position(array(3, 2, 1), 1)]` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_sql_function[collection:array_remove(array(1, 2, 1), 1)]` | wrong result | AssertionError: assert [2, 1] == [2] |
| `test_sql_function[collection:array_sort(array(3, 1, NULL, 2))]` | wrong result | AssertionError: assert [None, 1, 2, 3] == [1, 2, 3, None] |
| `test_sql_function[collection:sort_array(array(3, 1, 2), false)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `sort_array` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:sort_array(array(2, NULL, 1))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `sort_array` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:concat(array(1), array(2))]` | wrong result | AssertionError: assert '[1][2]' == [1, 2] |
| `test_sql_function[collection:reverse(array(1, 2, 3))]` | wrong result | AssertionError: assert ']3 ,2 ,1[' == [3, 2, 1] |
| `test_sql_function[collection:sequence(1, 5, 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `sequence` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:sequence(DATE'2024-01-01', DATE'2024-01-03', INTERVAL 1 DAY)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `sequence` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:element_at(array(1, 2, 3), -1)]` | type / schema mismatch | AnalysisException: Execution error: Function 'map_extract' user-defined coercion failed with: Internal error: Expected a Map type, got List(Int32). |
| `test_sql_function[collection:element_at(map('a', 1), 'a')]` | wrong result | AssertionError: assert [1] == 1 |
| `test_sql_function[collection:get(array(1, 2), 5)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `get` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:try_element_at(array(1), 5)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `try_element_at` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:array_prepend(array(1), 0)]` | type / schema mismatch | AnalysisException: array_prepend does not support type Int32. No function matches the given name and argument types 'array_prepend(List(Int32), Int32)'. You might need to add explicit type casts. |
| `test_sql_function[collection:array_insert(array(1, 3), 2, 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `array_insert` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:transform(array(1, 2), x -> x * 2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `transform` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:transform(array('a', 'b'), (x, i) -> concat(x, i))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `transform` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:filter(array(1, 2, 3), x -> x % 2 = 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `filter` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:aggregate(array(1, 2, 3), 0, (acc, x) -> acc + x)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `aggregate` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:reduce(array(1, 2, 3), 0, (acc, x) -> acc + x, acc -> acc * 10)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `reduce` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:exists(array(1, 2), x -> x > 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `exists` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:forall(array(1, 2), x -> x > 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `forall` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:zip_with(array(1, 2), array(3, 4), (x, y) -> x + y)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `zip_with` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:array_sort(array(3, 1, 2), (l, r) -> r - l)]` | error | AnalysisException: unresolved LambdaVariable r |
| `test_sql_function[collection:map_concat(map('a', 1), map('b', 2))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `map_concat` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:map_filter(map('a', 1, 'b', 2), (k, v) -> v > 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `map_filter` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:transform_values(map('a', 1), (k, v) -> v + 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `transform_values` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:transform_keys(map('a', 1), (k, v) -> upper(k))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `transform_keys` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:map_zip_with(map('a', 1), map('a', 2), (k, v1, v2) -> v1 + v2)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `map_zip_with` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:map_contains_key(map('a', 1), 'a')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `map_contains_key` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[collection:struct(1 AS a).a]` | error | AnalysisException: cannot find struct field: a |
| `test_sql_function[json_misc:to_json(named_struct('a', 1, 'b', 'x'))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:to_json(array(1, 2))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:to_json(map('a', 1))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:from_json('{"a": 1}', 'a INT')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `from_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:from_json('[1, 2]', 'array<int>')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `from_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:get_json_object('{"a": {"b": 1}}', '$.a.b')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `get_json_object` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:get_json_object('{"a": [1, 2]}', '$.a[1]')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `get_json_object` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:schema_of_json('[{"col": 0}]')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `schema_of_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:json_array_length('[1, 2, 3]')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `json_array_length` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:json_object_keys('{"a": 1, "b": 2}')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `json_object_keys` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:from_csv('1,abc', 'a INT, b STRING')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `from_csv` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:to_csv(named_struct('a', 1, 'b', 2))]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_csv` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:schema_of_csv('1,abc')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `schema_of_csv` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_sql_function[json_misc:monotonically_increasing_id()]` | not implemented / unsupported | UnsupportedOperationException: monotonically_increasing_id |
| `test_sql_function[json_misc:typeof(INTERVAL '1' DAY)]` | wrong result | AssertionError: assert 'interval day to second' == 'interval day' |
| `test_auto_column_name[-1]` | wrong result | AssertionError: assert ['(- 1)'] == ['-1'] |
| `test_auto_column_name[abs(-1)]` | wrong result | AssertionError: assert ['abs((- 1))'] == ['abs(-1)'] |
| `test_auto_column_name[INTERVAL '1' DAY]` | wrong result | AssertionError: assert ["INTERVAL '1...AY TO SECOND"] == ["INTERVAL '1' DAY"] |
| `test_auto_column_name[transform(array(1), x -> x + 1)]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `transform` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_auto_column_name[rand(1)]` | type / schema mismatch | AnalysisException: The function 'random' expected zero argument but received 1. No function matches the given name and argument types 'random(Int32)'. You might need to add explicit type casts. |
| `test_auto_column_name[if(true, 1, 2)]` | wrong result | AssertionError: assert ['if(true, 1, 2)'] == ['(IF(true, 1, 2))'] |
| `test_auto_column_name[1 div 2]` | wrong result | AssertionError: assert ['div(1, 2)'] == ['(1 div 2)'] |
| `test_auto_column_name[extract(YEAR FROM DATE'2024-01-01')]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `extract` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[element_at_map]` | wrong result | AssertionError: assert [1] == 1 |
| `test_dataframe_function[transform_lambda]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `transform` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[filter_lambda]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `filter` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[aggregate_lambda]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `aggregate` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[exists_lambda]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `exists` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[map_filter_lambda]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `map_filter` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[bround]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `bround` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[to_json_struct]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `to_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[from_json_schema_obj]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `from_json` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[date_add]` | type / schema mismatch | AnalysisException: Failed to coerce arguments to satisfy a call to 'date_add' function: coercion from Utf8, Int32 to the signature OneOf(Exact(Date32, Int8), Exact(Date32, Int16), Exact(Date32, Int32)) failed. No function matches the given |
| `test_dataframe_function[sort_array_desc]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `sort_array` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[split_limit]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `split` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[regexp_extract]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `regexp_extract` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[hash]` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `hash` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_dataframe_function[monotonic]` | not implemented / unsupported | UnsupportedOperationException: monotonically_increasing_id |

### io (16)

| Test | Category | Error |
| --- | --- | --- |
| `test_roundtrip_format[orc]` | not implemented / unsupported | UnsupportedOperationException: write format: orc |
| `test_roundtrip_format[avro]` | not implemented / unsupported | UnsupportedOperationException: write format: avro |
| `test_roundtrip_format[text]` | not implemented / unsupported | UnsupportedOperationException: write format: text |
| `test_json_shortcuts` | wrong result | AssertionError: assert ['id', 's', 'd', 'p'] == ['d', 'id', 'p', 's'] |
| `test_csv_options` | wrong result | AssertionError: assert [('a', 'bigin...('c', 'date')] == [('a', 'int')...('c', 'date')] |
| `test_csv_without_header_default_names` | wrong result | AssertionError: assert ['column_1', 'column_2'] == ['_c0', '_c1'] |
| `test_read_multiline_json` | error | SparkRuntimeException: Json error: Expected JSON record to be an object, found Array [Object {"a": Number(1)}, Object {"a": Number(2)}] |
| `test_partition_by` | wrong result | AssertionError: assert ['d', 'id', 's'] == ['d', 'id', 'p', 's'] |
| `test_partition_discovery_type_inference` | error | KeyError: 'year' |
| `test_save_as_table` | wrong result | AssertionError: assert 6 == 3 |
| `test_insert_into` | not implemented / unsupported | UnsupportedOperationException: Overwrites are not implemented yet for Parquet |
| `test_write_to_v2` | wrong result | AssertionError: assert 6 == 3 |
| `test_sql_on_files` | error | AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `parquet./private/var/folders/h_/cdg2zx090212402xhrwhv62w0000gn/T/pytest-of-marko/pytest-21/test_sql_on_files0/sof` cannot be found. |
| `test_read_nonexistent_path_error` | wrong result | AssertionError: Regex pattern did not match. |
| `test_write_json_options` | wrong result | AssertionError: assert '"x":null' in '{"y":"a"}\n' |
| `test_write_creates_success_marker` | wrong result | AssertionError: assert '_SUCCESS' in ['34kyYT75fuqOqM45_0.parquet'] |

### joins (7)

| Test | Category | Error |
| --- | --- | --- |
| `test_join_on_expression_keeps_both_keys` | wrong result | AssertionError: assert 9 == 2 |
| `test_join_on_multiple_conditions` | wrong result | AssertionError: assert [(2,), (2,), (2,)] == [(2,)] |
| `test_join_non_equi` | wrong result | AssertionError: assert 0 == 6 |
| `test_join_null_safe` | wrong result | AssertionError: assert 4 == 2 |
| `test_join_then_filter_on_qualified` | wrong result | AssertionError: assert [] == [(1,)] |
| `test_lateral_join` | not implemented / unsupported | UnsupportedOperationException: lateral join |
| `test_as_of_join` | not implemented / unsupported | UnsupportedOperationException: as of join |

### na_stat (4)

| Test | Category | Error |
| --- | --- | --- |
| `test_summary` | wrong result | AssertionError: assert ['min', 'mean...', '25%', ...] == ['count', 'me...', '50%', ...] |
| `test_approx_quantile` | wrong result | AssertionError: assert [1.0, 50.375, 100.0] == [1.0, 50.0, 100.0] |
| `test_freq_items` | not implemented / unsupported | UnsupportedOperationException: freqItems |
| `test_approx_quantile_exact_small` | wrong result | AssertionError: assert [1.5] == [1.0] |

### session (4)

| Test | Category | Error |
| --- | --- | --- |
| `test_analyze_input_files` | wrong result | AssertionError: assert (['file:///private/var/folders/h_/cdg2zx090212402xhrwhv62w0000gn/T/pytest-of-marko/pytest-21/test_analyze_input_files0/p/'] and False) |
| `test_same_semantics` | not implemented / unsupported | UnsupportedOperationException: handle analyze same semantics |
| `test_semantic_hash` | not implemented / unsupported | UnsupportedOperationException: handle analyze semantic hash |
| `test_large_result_streams_in_batches` | range()/table functions broken (DataFusion TableFunctionImpl API) | SparkRuntimeException: TableFunctionImpl::call is not implemented. Implement TableFunctionImpl::call_with_args instead. |

### show (1)

| Test | Category | Error |
| --- | --- | --- |
| `test_show_vertical` | wrong result | AssertionError: assert '-RECORD 0\n ...\n b / x \n\n' == '-RECORD 0--\...   / x   \n\n' |

### sql (29)

| Test | Category | Error |
| --- | --- | --- |
| `test_range_tvf` | range()/table functions broken (DataFusion TableFunctionImpl API) | SparkRuntimeException: TableFunctionImpl::call is not implemented. Implement TableFunctionImpl::call_with_args instead. |
| `test_range_tvf_step` | range()/table functions broken (DataFusion TableFunctionImpl API) | SparkRuntimeException: TableFunctionImpl::call is not implemented. Implement TableFunctionImpl::call_with_args instead. |
| `test_group_by_all` | error | AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `ALL` cannot be resolved. Did you mean one of the following? [`k`]. |
| `test_order_by_all` | error | AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `ALL` cannot be resolved. Did you mean one of the following? [`k`]. |
| `test_grouping_id` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `grouping_id` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_set_operations` | wrong result | AssertionError: assert [(1,), (3,)] == [(1,), (2,), (3,)] |
| `test_window_sql` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_named_window` | not implemented / unsupported | PySparkTypeError: [UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION] uint64 is not supported in conversion to Arrow. |
| `test_qualify` | error | IllegalArgumentException: invalid argument: found QUALIFY at 77:84 expected 'AS', identifier, 'NATURAL', 'INNER', 'CROSS', 'OUTER', 'SEMI', 'ANTI', 'LEFT', 'RIGHT', 'FULL', 'JOIN', ',', 'LATERAL', 'WHERE', 'GROUP', 'HAVING', 'INTERSECT', 'UNION', |
| `test_lateral_view_outer` | wrong result | AssertionError: assert [] == [(1, None)] |
| `test_posexplode` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `posexplode` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_stack` | missing function | AnalysisException: [UNRESOLVED_ROUTINE] Cannot resolve routine `stack` on search path [`system`.`builtin`, `system`.`session`]. |
| `test_lateral_subquery` | not implemented / unsupported | UnsupportedOperationException: lateral join |
| `test_pivot_sql` | error | IllegalArgumentException: invalid argument: found c at 126:127 expected '(' |
| `test_tablesample` | error | IllegalArgumentException: invalid argument: found TABLESAMPLE at 25:36 expected 'AS', identifier, 'NATURAL', 'INNER', 'CROSS', 'OUTER', 'SEMI', 'ANTI', 'LEFT', 'RIGHT', 'FULL', 'JOIN', ',', 'LATERAL', 'WHERE', 'GROUP', 'HAVING', 'INTERSECT', 'UNI |
| `test_sql_with_dataframe_kwargs` | error | AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `_pyspark_connect_temp_view_75873d455a6f4c8a9c10feab672cd6e7` cannot be found. |
| `test_identifier_clause` | not implemented / unsupported | UnsupportedOperationException: dynamic table |
| `test_create_table_insert_select` | wrong result | AssertionError: assert [(1, 'a'), (1...(2, 'b'), ...] == [(1, 'a'), (2, 'b'), (3, 'c')] |
| `test_ctas` | wrong result | AssertionError: assert [(1, 'x'), (1, 'x'), (1, 'x')] == [(1, 'x')] |
| `test_insert_by_column_list` | wrong result | AssertionError: assert [(1, 'x'), (1, 'x'), (1, 'x')] == [(1, 'x')] |
| `test_use_database` | type / schema mismatch | IllegalArgumentException: invalid argument: found db_use at 4:10 expected 'DATABASE', 'SCHEMA', 'NAMESPACE', or 'CATALOG' |
| `test_truncate_table` | not implemented / unsupported | UnsupportedOperationException: TRUNCATE TABLE |
| `test_alter_table_rename` | not implemented / unsupported | UnsupportedOperationException: command: AlterTable |
| `test_set_shows_value` | not implemented / unsupported | UnsupportedOperationException: show property |
| `test_show_tables` | error | PySparkAttributeError: [ATTRIBUTE_NOT_SUPPORTED] Attribute `tableName` is not supported. |
| `test_describe_function` | not implemented / unsupported | UnsupportedOperationException: command: DescribeFunction |
| `test_declare_variable` | error | IllegalArgumentException: invalid argument: found DECLARE at 0:7 expected something else, ';', statement, or end of input |
| `test_interval_literal` | wrong result | AssertionError: assert [("INTERVAL '...ar to month')] == [("INTERVAL '...terval year')] |
| `test_duplicate_output_column_names` | type / schema mismatch | AnalysisException: Schema contains qualified field name __dup_1.a and unqualified field name a which would be ambiguous |

## Function coverage probe

526 functions from `pyspark.sql.functions`: **256** resolved, **23** exist but rejected the probe arguments, **246** missing, **1** other errors.

### Missing functions

`aes_decrypt`, `aes_encrypt`, `aggregate`, `array_insert`, `assert_true`, `bitmap_and_agg`, `bitmap_construct_agg`, `bitmap_or_agg`, `bround`, `collate`, `collation`, `collect_union`, `conv`, `convert_timezone`, `count_min_sketch`, `counter_diff`, `curdate`, `current_path`, `current_timezone`, `date_from_unix_date`, `day`, `dayname`, `dayofmonth`, `dayofweek`, `dayofyear`, `e`, `endswith`, `exists`, `explode`, `explode_outer`, `extract`, `filter`, `forall`, `format_number`, `from_base32`, `from_csv`, `from_json`, `from_xml`, `get`, `get_json_object`, `grouping_id`, `hash`, `histogram_numeric`, `hll_sketch_agg`, `hll_sketch_estimate`, `hll_union`, `hll_union_agg`, `hmac`, `input_file_block_length`, `input_file_block_start`, `is_valid_variant`, `is_variant_null`, `jaro_winkler_similarity`, `java_method`, `json_array_length`, `json_object_keys`, `kll_merge_agg_bigint`, `kll_merge_agg_double`, `kll_merge_agg_float`, `kll_sketch_agg_bigint`, `kll_sketch_agg_double`, `kll_sketch_agg_float`, `kll_sketch_get_n_bigint`, `kll_sketch_get_n_double`, `kll_sketch_get_n_float`, `kll_sketch_get_quantile_bigint`, `kll_sketch_get_quantile_double`, `kll_sketch_get_quantile_float`, `kll_sketch_get_rank_bigint`, `kll_sketch_get_rank_double`, `kll_sketch_get_rank_float`, `kll_sketch_merge_bigint`, `kll_sketch_merge_double`, `kll_sketch_merge_float`, `kll_sketch_to_string_bigint`, `kll_sketch_to_string_double`, `kll_sketch_to_string_float`, `kurtosis`, `listagg`, `listagg_distinct`, `localtimestamp`, `log1p`, `make_timestamp`, `make_timestamp_ltz`, `make_timestamp_ntz`, `make_ym_interval`, `map_concat`, `map_contains_key`, `map_filter`, `map_zip_with`, `mask`, `max_by`, `min_by`, `mode`, `month`, `months_between`, `negate`, `nullifzero`, `parse_json`, `percentile`, `posexplode`, `posexplode_outer`, `product`, `quarter`, `raise_error`, `randn`, `randstr`, `reduce`, `reflect`, `regexp_extract`, `regexp_extract_all`, `regexp_substr`, `schema_of_csv`, `schema_of_json`, `schema_of_variant`, `schema_of_variant_agg`, `schema_of_xml`, `sentences`, `sequence`, `session_window`, `skewness`, `sort_array`, `split`, `st_asbinary`, `st_geogfromwkb`, `st_geomfromwkb`, `st_setsrid`, `st_srid`, `stack`, `startswith`, `string_agg_distinct`, `theta_difference`, `theta_intersection`, `theta_intersection_agg`, `theta_sketch_agg`, `theta_sketch_estimate`, `theta_union`, `theta_union_agg`, `time_bucket`, `time_diff`, `time_from_micros`, `time_from_millis`, `time_from_seconds`, `time_to_micros`, `time_to_millis`, `time_to_seconds`, `timestamp_add`, `timestamp_diff`, `timestamp_micros`, `timestamp_millis`, `timestamp_nanos`, `timestamp_seconds`, `to_base32`, `to_binary`, `to_csv`, `to_json`, `to_number`, `to_timestamp_ltz`, `to_timestamp_ntz`, `to_unix_timestamp`, `to_varchar`, `to_variant_object`, `to_xml`, `transform`, `transform_keys`, `transform_values`, `try_add`, `try_aes_decrypt`, `try_avg`, `try_divide`, `try_element_at`, `try_make_interval`, `try_make_timestamp`, `try_make_timestamp_ltz`, `try_make_timestamp_ntz`, `try_mod`, `try_multiply`, `try_parse_json`, `try_reflect`, `try_subtract`, `try_to_binary`, `try_to_date`, `try_to_number`, `try_to_time`, `try_to_timestamp`, `try_validate_utf8`, `try_variant_array_append`, `try_variant_get`, `try_variant_insert`, `try_variant_set`, `tuple_difference_double`, `tuple_difference_integer`, `tuple_difference_theta_double`, `tuple_difference_theta_integer`, `tuple_intersection_agg_double`, `tuple_intersection_agg_integer`, `tuple_intersection_double`, `tuple_intersection_integer`, `tuple_intersection_theta_double`, `tuple_intersection_theta_integer`, `tuple_sketch_agg_double`, `tuple_sketch_agg_integer`, `tuple_sketch_estimate_double`, `tuple_sketch_estimate_integer`, `tuple_sketch_summary_double`, `tuple_sketch_summary_integer`, `tuple_sketch_theta_double`, `tuple_sketch_theta_integer`, `tuple_union_agg_double`, `tuple_union_agg_integer`, `tuple_union_double`, `tuple_union_integer`, `tuple_union_theta_double`, `tuple_union_theta_integer`, `uniform`, `unix_nanos`, `unix_timestamp`, `validate_utf8`, `variant_array_append`, `variant_delete`, `variant_get`, `variant_insert`, `variant_set`, `variant_strip_nulls`, `vector_avg`, `vector_cosine_similarity`, `vector_inner_product`, `vector_l2_distance`, `vector_norm`, `vector_normalize`, `vector_sum`, `weekofyear`, `window`, `window_time`, `xpath`, `xpath_boolean`, `xpath_double`, `xpath_float`, `xpath_int`, `xpath_long`, `xpath_number`, `xpath_short`, `xpath_string`, `year`, `zeroifnull`, `zip_with`

### Other probe errors

| Function | Error |
| --- | --- |
| `monotonically_increasing_id` | monotonically_increasing_id |

