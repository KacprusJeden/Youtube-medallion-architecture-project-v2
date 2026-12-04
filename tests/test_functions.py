from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from youtube_channel_analytics_medallion.bronze.schemas import (
    CHANNEL_SCHEMA,
    COMMENT_SCHEMA,
    VIDEO_SCHEMA,
)
from youtube_channel_analytics_medallion.silver import functions as fs
from youtube_channel_analytics_medallion.silver.schemas import (
    HUB_CHANNEL_SCHEMA,
    HUB_COMMENT_SCHEMA,
    HUB_VIDEO_SCHEMA,
    LINK_COMMENT_SCHEMA,
    LINK_VIDEO_SCHEMA,
    SAT_CHANNEL_SCHEMA,
    SAT_COMMENT_SCHEMA,
    SAT_VIDEO_SCHEMA,
)

MOD = "youtube_channel_analytics_medallion.silver.functions"


def _column_mock() -> MagicMock:
    """MagicMock does not implement ordering operators by default; Column does."""
    column = MagicMock(name="column")
    for op in ("__lt__", "__le__", "__gt__", "__ge__"):
        setattr(column, op, MagicMock(return_value=MagicMock()))
    return column


def _df_with(schema: StructType) -> MagicMock:
    df = MagicMock(name="df")
    df.schema = schema
    return df


# =====================================================
# get_date_of_data
# =====================================================

class TestGetDateOfData:
    def test_with_value_uses_to_date(self):
        with patch(f"{MOD}.to_date") as to_date, patch(f"{MOD}.lit") as lit, patch(f"{MOD}.expr") as expr:
            result = fs.get_date_of_data("2026-11-02")

        lit.assert_called_once_with("2026-11-02")
        to_date.assert_called_once_with(lit.return_value, "yyyy-MM-dd")
        expr.assert_not_called()
        assert result is to_date.return_value

    @pytest.mark.parametrize("value", [None, ""])
    def test_without_value_uses_current_date(self, value):
        with patch(f"{MOD}.to_date") as to_date, patch(f"{MOD}.expr") as expr:
            result = fs.get_date_of_data(value)

        expr.assert_called_once_with("current_date()")
        to_date.assert_not_called()
        assert result is expr.return_value


# =====================================================
# ensure_table_exists
# =====================================================

class TestEnsureTableExists:
    @pytest.mark.parametrize("exists", [True, False])
    def test_returns_catalog_result(self, exists):
        spark = MagicMock()
        spark.catalog.tableExists.return_value = exists

        assert fs.ensure_table_exists(spark, "silver.yt.hub_video") is exists
        spark.catalog.tableExists.assert_called_once_with("silver.yt.hub_video")

    def test_exception_returns_false(self):
        spark = MagicMock()
        spark.catalog.tableExists.side_effect = RuntimeError("boom")

        assert fs.ensure_table_exists(spark, "t") is False


# =====================================================
# get_current_bronze
# =====================================================

class TestGetCurrentBronze:
    def test_reads_delta_table_and_filters_by_date(self):
        spark = MagicMock()
        date_col = MagicMock(name="date_of_data")
        bronze_df = MagicMock()

        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value="bronze.yt.videos") as pattern,
            patch(f"{MOD}.DeltaTable") as delta,
            patch(f"{MOD}.col"),
        ):
            delta.forName.return_value.toDF.return_value = bronze_df
            result = fs.get_current_bronze(spark, "videos", date_col)

        pattern.assert_called_once_with(layer="bronze", dataset_type="videos", date_of_data=date_col)
        delta.forName.assert_called_once_with(spark, "bronze.yt.videos")
        bronze_df.filter.assert_called_once()
        assert result is bronze_df.filter.return_value

    def test_no_date_skips_filter(self):
        bronze_df = MagicMock()

        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value="bronze.yt.videos"),
            patch(f"{MOD}.DeltaTable") as delta,
        ):
            delta.forName.return_value.toDF.return_value = bronze_df
            result = fs.get_current_bronze(MagicMock(), "videos", None)

        bronze_df.filter.assert_not_called()
        assert result is bronze_df

    @pytest.mark.parametrize(
        "dataset_type, schema",
        [("comments", COMMENT_SCHEMA), ("videos", VIDEO_SCHEMA), ("channels", CHANNEL_SCHEMA)],
    )
    def test_missing_table_falls_back_to_empty_df_with_schema(self, dataset_type, schema):
        spark = MagicMock()

        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value="x"),
            patch(f"{MOD}.DeltaTable") as delta,
        ):
            delta.forName.side_effect = Exception("table not found")
            result = fs.get_current_bronze(spark, dataset_type, None)

        spark.createDataFrame.assert_called_once_with([], schema=schema)
        assert result is spark.createDataFrame.return_value

    def test_unknown_dataset_type_raises(self):
        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value="x"),
            patch(f"{MOD}.DeltaTable") as delta,
        ):
            delta.forName.side_effect = Exception("table not found")
            with pytest.raises(ValueError, match="Unknown dataset_type: foo"):
                fs.get_current_bronze(MagicMock(), "foo", None)


# =====================================================
# get_current_silver
# =====================================================

TABLES = ("hub_t", "sat_t", "link_t", "invalid_path")


class TestGetCurrentSilver:
    def test_existing_tables_are_read_from_catalog(self):
        spark = MagicMock()

        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value=TABLES),
            patch(f"{MOD}.ensure_table_exists", return_value=True),
        ):
            hub, sat, link = fs.get_current_silver(spark, "videos")

        assert [c.args[0] for c in spark.table.call_args_list] == ["hub_t", "sat_t", "link_t"]
        spark.createDataFrame.assert_not_called()
        assert hub is sat is link is spark.table.return_value

    @pytest.mark.parametrize(
        "dataset_type, expected",
        [
            ("videos", (HUB_VIDEO_SCHEMA, SAT_VIDEO_SCHEMA, LINK_VIDEO_SCHEMA)),
            ("comments", (HUB_COMMENT_SCHEMA, SAT_COMMENT_SCHEMA, LINK_COMMENT_SCHEMA)),
        ],
    )
    def test_missing_tables_become_empty_dfs_with_schemas(self, dataset_type, expected):
        spark = MagicMock()

        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value=TABLES),
            patch(f"{MOD}.ensure_table_exists", return_value=False),
        ):
            result = fs.get_current_silver(spark, dataset_type)

        assert len(result) == 3
        assert [c.kwargs["schema"] for c in spark.createDataFrame.call_args_list] == list(expected)
        spark.table.assert_not_called()

    def test_channels_have_no_link(self):
        spark = MagicMock()

        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value=TABLES),
            patch(f"{MOD}.ensure_table_exists", return_value=False),
        ):
            hub, sat, link = fs.get_current_silver(spark, "channels")

        assert link is None
        assert [c.kwargs["schema"] for c in spark.createDataFrame.call_args_list] == [
            HUB_CHANNEL_SCHEMA,
            SAT_CHANNEL_SCHEMA,
        ]

    def test_none_table_name_falls_back_to_empty_df(self):
        spark = MagicMock()

        with (
            patch(f"{MOD}.wtm.get_data_dir_pattern", return_value=(None, None, None, None)),
            patch(f"{MOD}.ensure_table_exists") as exists,
        ):
            fs.get_current_silver(spark, "videos")

        exists.assert_not_called()
        assert spark.createDataFrame.call_count == 3

    def test_unknown_dataset_type_raises(self):
        with patch(f"{MOD}.wtm.get_data_dir_pattern", return_value=TABLES):
            with pytest.raises(ValueError, match="Unknown dataset_type: foo"):
                fs.get_current_silver(MagicMock(), "foo")


# =====================================================
# get_hash_values
# =====================================================

class TestGetHashValues:
    def test_single_column_is_hashed_directly(self):
        c = MagicMock()
        with (
            patch("pyspark.sql.functions.sha2") as sha2,
            patch("pyspark.sql.functions.concat_ws") as concat_ws,
        ):
            result = fs.get_hash_values(c)

        sha2.assert_called_once_with(c, 256)
        concat_ws.assert_not_called()
        assert result is sha2.return_value

    def test_multiple_columns_are_concatenated_with_separator(self):
        a, b, c = MagicMock(), MagicMock(), MagicMock()
        with (
            patch("pyspark.sql.functions.sha2") as sha2,
            patch("pyspark.sql.functions.concat_ws") as concat_ws,
        ):
            result = fs.get_hash_values(a, b, c)

        concat_ws.assert_called_once_with("||", a, b, c)
        sha2.assert_called_once_with(concat_ws.return_value, 256)
        assert result is sha2.return_value


# =====================================================
# get_scd2_closes
# =====================================================

class TestGetScd2Closes:
    @pytest.mark.parametrize(
        "dataset_type, group_cols",
        [
            ("comments", ["hk_comment", "hk_video", "hk_channel"]),
            ("videos", ["hk_video", "hk_channel"]),
            ("channels", ["hk_channel"]),
        ],
    )
    def test_groups_by_dataset_keys_and_caches(self, dataset_type, group_cols):
        silver_table = MagicMock()
        filtered = silver_table.toDF.return_value.filter.return_value
        grouped = filtered.groupBy.return_value

        with patch(f"{MOD}.col", return_value=_column_mock()), patch(f"{MOD}.min") as min_:
            result = fs.get_scd2_closes(dataset_type, silver_table, MagicMock())

        filtered.groupBy.assert_called_once_with(*group_cols)
        min_.assert_called_once_with("valid_from")
        min_.return_value.alias.assert_called_once_with("next_val")
        grouped.agg.assert_called_once_with(min_.return_value.alias.return_value)
        assert result is grouped.agg.return_value.cache.return_value

    def test_unknown_dataset_type_raises(self):
        with pytest.raises(ValueError, match="Unknown dataset_type: foo"):
            fs.get_scd2_closes("foo", MagicMock(), MagicMock())

    def test_spark_errors_are_propagated(self):
        silver_table = MagicMock()
        silver_table.toDF.side_effect = RuntimeError("boom")

        with patch(f"{MOD}.col", return_value=_column_mock()):
            with pytest.raises(RuntimeError, match="boom"):
                fs.get_scd2_closes("videos", silver_table, MagicMock())


# =====================================================
# assert_schema
# =====================================================

class TestAssertSchema:
    SCHEMA = StructType([
        StructField("a", StringType()),
        StructField("b", IntegerType()),
    ])

    def test_matching_schema_passes(self):
        fs.assert_schema(_df_with(self.SCHEMA), self.SCHEMA)

    def test_extra_columns_in_df_are_allowed(self):
        df_schema = StructType(self.SCHEMA.fields + [StructField("c", StringType())])
        fs.assert_schema(_df_with(df_schema), self.SCHEMA)

    def test_column_order_is_irrelevant(self):
        df_schema = StructType(list(reversed(self.SCHEMA.fields)))
        fs.assert_schema(_df_with(df_schema), self.SCHEMA)

    def test_nullability_is_ignored(self):
        df_schema = StructType([
            StructField("a", StringType(), False),
            StructField("b", IntegerType(), False),
        ])
        fs.assert_schema(_df_with(df_schema), self.SCHEMA)

    def test_missing_columns_raise_sorted(self):
        expected = StructType([
            StructField("z", StringType()),
            StructField("a", StringType()),
            StructField("b", IntegerType()),
        ])
        df_schema = StructType([StructField("b", IntegerType())])

        with pytest.raises(ValueError, match=r"missing columns \['a', 'z'\]"):
            fs.assert_schema(_df_with(df_schema), expected)

    def test_type_mismatch_raises(self):
        df_schema = StructType([
            StructField("a", StringType()),
            StructField("b", LongType()),
        ])

        with pytest.raises(ValueError, match="Schema type mismatches") as exc:
            fs.assert_schema(_df_with(df_schema), self.SCHEMA)

        assert "b: expected IntegerType" in str(exc.value)
        assert "a:" not in str(exc.value)

    def test_missing_is_reported_before_mismatch(self):
        df_schema = StructType([StructField("a", LongType())])

        with pytest.raises(ValueError, match="missing columns"):
            fs.assert_schema(_df_with(df_schema), self.SCHEMA)
