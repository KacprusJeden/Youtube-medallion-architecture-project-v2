from unittest.mock import MagicMock, patch

import pytest

from youtube_channel_analytics_medallion.silver import transform as tr
from youtube_channel_analytics_medallion.silver.schemas import (
    HUB_CHANNEL_SCHEMA,
    SAT_CHANNEL_SCHEMA,
    SAT_COMMENT_SCHEMA,
    SAT_VIDEO_SCHEMA,
)

MOD = "youtube_channel_analytics_medallion.silver.transform"


@pytest.fixture
def silver_globals(monkeypatch):
    """transform.py keeps spark and table names as module globals set in main()."""
    spark = MagicMock(name="spark")
    monkeypatch.setattr(tr, "spark", spark, raising=False)
    monkeypatch.setattr(tr, "hub_tab", "silver.yt.hub_x", raising=False)
    monkeypatch.setattr(tr, "sat_tab", "silver.yt.sat_x", raising=False)
    monkeypatch.setattr(tr, "link_tab", "silver.yt.link_x", raising=False)
    return spark


@pytest.fixture
def no_spark_columns():
    """Replace pyspark column helpers (they need a live SparkContext) with mocks."""
    names = ["col", "lit", "lead", "when", "date_sub", "current_timestamp", "Window"]
    patchers = [patch(f"{MOD}.{n}") for n in names]
    mocks = {n: p.start() for n, p in zip(names, patchers)}
    column = MagicMock(name="column")
    for op in ("__lt__", "__le__", "__gt__", "__ge__"):  # MagicMock lacks ordering ops by default
        setattr(column, op, MagicMock(return_value=MagicMock()))
    mocks["col"].return_value = column
    yield mocks
    for p in patchers:
        p.stop()


def _writer_chain(df):
    """Return the terminal `saveAsTable` mock of df.write.format().mode()."""
    return df.write.format.return_value.mode.return_value.saveAsTable


# =====================================================
# truncate_table
# =====================================================

class TestTruncateTable:
    def test_truncates_existing_table(self):
        spark = MagicMock()
        with patch(f"{MOD}.fs.ensure_table_exists", return_value=True):
            tr.truncate_table(spark, "silver.yt.hub_video")

        spark.sql.assert_called_once_with("TRUNCATE TABLE silver.yt.hub_video")

    def test_skips_missing_table(self):
        spark = MagicMock()
        with patch(f"{MOD}.fs.ensure_table_exists", return_value=False):
            tr.truncate_table(spark, "silver.yt.hub_video")

        spark.sql.assert_not_called()


# =====================================================
# transform_silver_hub
# =====================================================

class TestTransformSilverHub:
    @pytest.mark.parametrize(
        "dataset_type, id_col, hash_col",
        [
            ("channels", "channel_id", "hk_channel"),
            ("videos", "video_id", "hk_video"),
            ("comments", "comment_id", "hk_comment"),
        ],
    )
    def test_dedups_by_hash_and_appends_new_rows(self, silver_globals, no_spark_columns, dataset_type, id_col, hash_col):
        bronze, silver = MagicMock(), MagicMock()
        deduped = bronze.select.return_value.dropDuplicates.return_value
        new_rows = deduped.join.return_value
        new_rows.take.return_value = [object()]

        with patch(f"{MOD}.fs.get_hash_values") as hashed, patch(f"{MOD}.fs.assert_schema") as assert_schema:
            tr.transform_silver_hub(dataset_type, bronze, silver)

        hashed.assert_called_once()
        hashed.return_value.alias.assert_called_once_with(hash_col)
        no_spark_columns["col"].assert_any_call(id_col)
        bronze.select.return_value.dropDuplicates.assert_called_once_with([hash_col])
        assert_schema.assert_called_once()
        deduped.join.assert_called_once_with(silver, on=hash_col, how="left_anti")
        _writer_chain(new_rows).assert_called_once_with("silver.yt.hub_x")
        new_rows.write.format.assert_called_once_with("delta")
        new_rows.write.format.return_value.mode.assert_called_once_with("append")

    def test_uses_matching_schema(self, silver_globals, no_spark_columns):
        bronze = MagicMock()
        with patch(f"{MOD}.fs.get_hash_values"), patch(f"{MOD}.fs.assert_schema") as assert_schema:
            tr.transform_silver_hub("channels", bronze, MagicMock())

        assert assert_schema.call_args.args[1] is HUB_CHANNEL_SCHEMA

    def test_nothing_new_means_no_write(self, silver_globals, no_spark_columns):
        bronze = MagicMock()
        new_rows = bronze.select.return_value.dropDuplicates.return_value.join.return_value
        new_rows.take.return_value = []

        with patch(f"{MOD}.fs.get_hash_values"), patch(f"{MOD}.fs.assert_schema"):
            tr.transform_silver_hub("videos", bronze, MagicMock())

        new_rows.write.format.assert_not_called()

    def test_unknown_dataset_type_raises(self):
        with pytest.raises(ValueError, match="Unknown dataset_type: foo"):
            tr.transform_silver_hub("foo", MagicMock(), MagicMock())

    def test_schema_mismatch_prevents_write(self, silver_globals, no_spark_columns):
        bronze = MagicMock()
        with (
            patch(f"{MOD}.fs.get_hash_values"),
            patch(f"{MOD}.fs.assert_schema", side_effect=ValueError("bad schema")),
        ):
            with pytest.raises(ValueError, match="bad schema"):
                tr.transform_silver_hub("videos", bronze, MagicMock())

        bronze.select.return_value.dropDuplicates.return_value.join.assert_not_called()


# =====================================================
# transform_silver_link
# =====================================================

class TestTransformSilverLink:
    def test_channels_have_no_link(self):
        bronze = MagicMock()
        tr.transform_silver_link("channels", bronze, MagicMock())
        bronze.select.assert_not_called()

    @pytest.mark.parametrize(
        "dataset_type, link_hash, n_hash_calls",
        [("videos", "hk_link_video", 3), ("comments", "hk_link_comment", 3)],
    )
    def test_appends_new_links(self, silver_globals, no_spark_columns, dataset_type, link_hash, n_hash_calls):
        bronze, silver = MagicMock(), MagicMock()
        deduped = bronze.select.return_value.dropDuplicates.return_value
        new_rows = deduped.join.return_value
        new_rows.isEmpty.return_value = False

        with patch(f"{MOD}.fs.get_hash_values") as hashed, patch(f"{MOD}.fs.assert_schema") as assert_schema:
            tr.transform_silver_link(dataset_type, bronze, silver)

        assert hashed.call_count == n_hash_calls
        assert hashed.return_value.alias.call_args_list[0].args == (link_hash,)
        bronze.select.return_value.dropDuplicates.assert_called_once_with([link_hash])
        assert_schema.assert_called_once()
        deduped.join.assert_called_once_with(silver, on=link_hash, how="left_anti")
        _writer_chain(new_rows).assert_called_once_with("silver.yt.link_x")

    def test_nothing_new_means_no_write(self, silver_globals, no_spark_columns):
        bronze = MagicMock()
        new_rows = bronze.select.return_value.dropDuplicates.return_value.join.return_value
        new_rows.isEmpty.return_value = True

        with patch(f"{MOD}.fs.get_hash_values"), patch(f"{MOD}.fs.assert_schema"):
            tr.transform_silver_link("videos", bronze, MagicMock())

        new_rows.write.format.assert_not_called()

    def test_unknown_dataset_type_raises(self):
        with pytest.raises(ValueError, match="Unknown dataset_type: foo"):
            tr.transform_silver_link("foo", MagicMock(), MagicMock())


# =====================================================
# transform_silver_satelite
# =====================================================

class TestTransformSilverSatellite:
    def test_unknown_dataset_type_raises(self):
        with pytest.raises(ValueError, match="Unknown dataset_type: foo"):
            tr.transform_silver_satelite("full", "foo", MagicMock(), MagicMock())

    @pytest.mark.parametrize(
        "dataset_type, schema, hashed_keys",
        [
            ("channels", SAT_CHANNEL_SCHEMA, ["hk_channel"]),
            ("videos", SAT_VIDEO_SCHEMA, ["hk_channel", "hk_video"]),
            ("comments", SAT_COMMENT_SCHEMA, ["hk_channel", "hk_video", "hk_comment"]),
        ],
    )
    @pytest.mark.parametrize("mode", ["full", "reload"])
    def test_full_and_reload_overwrite_whole_table(
        self, silver_globals, no_spark_columns, dataset_type, schema, hashed_keys, mode
    ):
        bronze = MagicMock()
        with_hashes = bronze.withColumns.return_value
        final = with_hashes.withColumns.return_value.select.return_value

        with patch(f"{MOD}.fs.get_hash_values"), patch(f"{MOD}.fs.assert_schema") as assert_schema:
            tr.transform_silver_satelite(mode, dataset_type, bronze, MagicMock(), None)

        # hash_diff + business-key hashes are added first
        added = bronze.withColumns.call_args.args[0]
        assert set(added) == {"hash_diff", *hashed_keys}

        # SCD2 columns are added and projected to the target schema
        scd2 = with_hashes.withColumns.call_args.args[0]
        assert set(scd2) == {"valid_from", "valid_to", "is_current"}
        with_hashes.withColumns.return_value.select.assert_called_once_with(schema.fieldNames())

        # window is partitioned by the dataset's keys
        no_spark_columns["Window"].partitionBy.assert_called_once_with(*hashed_keys)

        assert_schema.assert_called_once_with(final, schema)
        final.write.format.assert_called_once_with("delta")
        final.write.format.return_value.mode.assert_called_once_with("overwrite")
        _writer_chain(final).assert_called_once_with("silver.yt.sat_x")

    def test_full_mode_does_not_filter_by_date(self, silver_globals, no_spark_columns):
        bronze = MagicMock()
        with_hashes = bronze.withColumns.return_value

        with patch(f"{MOD}.fs.get_hash_values"), patch(f"{MOD}.fs.assert_schema"):
            tr.transform_silver_satelite("full", "videos", bronze, MagicMock(), MagicMock())

        with_hashes.filter.assert_not_called()

    def test_incremental_filters_and_delegates(self, silver_globals, no_spark_columns):
        bronze, date = MagicMock(), MagicMock()
        filtered = bronze.withColumns.return_value.filter.return_value

        with (
            patch(f"{MOD}.fs.get_hash_values"),
            patch(f"{MOD}.load_satellite_incremental") as incremental,
            patch(f"{MOD}.load_satellite_reload_date") as reload_date,
        ):
            tr.transform_silver_satelite("incremental", "videos", bronze, MagicMock(), date)

        bronze.withColumns.return_value.filter.assert_called_once()
        incremental.assert_called_once_with(
            source_df=filtered,
            key_columns=["hk_channel", "hk_video"],
            date_of_data=date,
        )
        reload_date.assert_not_called()

    def test_reload_date_filters_and_delegates(self, silver_globals, no_spark_columns):
        bronze, date = MagicMock(), MagicMock()
        filtered = bronze.withColumns.return_value.filter.return_value

        with (
            patch(f"{MOD}.fs.get_hash_values"),
            patch(f"{MOD}.load_satellite_incremental") as incremental,
            patch(f"{MOD}.load_satellite_reload_date") as reload_date,
        ):
            tr.transform_silver_satelite("reload_date", "comments", bronze, MagicMock(), date)

        reload_date.assert_called_once_with(
            source_df=filtered,
            dataset_type="comments",
            key_columns=["hk_channel", "hk_video", "hk_comment"],
            date_of_data=date,
            schema=SAT_COMMENT_SCHEMA,
        )
        incremental.assert_not_called()

    def test_incremental_without_date_skips_filter(self, silver_globals, no_spark_columns):
        bronze = MagicMock()
        with_hashes = bronze.withColumns.return_value

        with patch(f"{MOD}.fs.get_hash_values"), patch(f"{MOD}.load_satellite_incremental") as incremental:
            tr.transform_silver_satelite("incremental", "channels", bronze, MagicMock(), None)

        with_hashes.filter.assert_not_called()
        assert incremental.call_args.kwargs["source_df"] is with_hashes

    def test_errors_are_propagated(self, silver_globals, no_spark_columns):
        bronze = MagicMock()
        bronze.withColumns.side_effect = RuntimeError("boom")

        with patch(f"{MOD}.fs.get_hash_values"):
            with pytest.raises(RuntimeError, match="boom"):
                tr.transform_silver_satelite("full", "videos", bronze, MagicMock(), None)


# =====================================================
# load_satellite_incremental
# =====================================================

class TestLoadSatelliteIncremental:
    @pytest.fixture
    def setup(self, silver_globals, no_spark_columns):
        source = MagicMock(name="source_df")
        source.withColumn.return_value = source
        changed = source.alias.return_value.join.return_value.filter.return_value.select.return_value
        table = MagicMock(name="delta_table")
        table.toDF.return_value.columns = ["hk_video", "hash_diff", "valid_from"]

        with patch(f"{MOD}.DeltaTable") as delta:
            delta.forName.return_value = table
            yield source, changed, table, delta

    def test_no_changes_skips_merge(self, setup):
        source, changed, table, _ = setup
        changed.isEmpty.return_value = True

        tr.load_satellite_incremental(source, "hk_video", MagicMock())

        table.alias.assert_not_called()

    def test_changes_are_merged_with_expire_and_insert(self, setup):
        source, changed, table, delta = setup
        changed.isEmpty.return_value = False
        expire, insert = MagicMock(name="expire"), MagicMock(name="insert")
        changed.withColumn.side_effect = [expire, insert]

        tr.load_satellite_incremental(source, ["hk_channel", "hk_video"], MagicMock())

        delta.forName.assert_called_once_with(tr.spark, "silver.yt.sat_x")
        expire.unionByName.assert_called_once_with(insert)

        merge = table.alias.return_value.merge
        staged = expire.unionByName.return_value.alias.return_value
        assert merge.call_args.args[0] is staged
        condition = merge.call_args.args[1]
        assert "t.`hk_channel` = s.`hk_channel`" in condition
        assert "t.`hk_video` = s.`hk_video`" in condition
        assert "t.is_current = true" in condition
        assert "s._merge_action = 'expire'" in condition

        matched = merge.return_value.whenMatchedUpdate
        assert matched.call_args.kwargs["set"] == {
            "valid_to": "date_sub(s.valid_from, 1)",
            "is_current": "false",
        }
        not_matched = matched.return_value.whenNotMatchedInsert
        assert not_matched.call_args.kwargs["condition"] == "s._merge_action = 'insert'"
        assert not_matched.call_args.kwargs["values"] == {
            "hk_video": "s.`hk_video`",
            "hash_diff": "s.`hash_diff`",
            "valid_from": "s.`valid_from`",
        }
        not_matched.return_value.execute.assert_called_once_with()

    def test_string_key_is_accepted(self, setup):
        source, changed, table, _ = setup
        changed.isEmpty.return_value = False

        tr.load_satellite_incremental(source, "hk_video", MagicMock())

        condition = table.alias.return_value.merge.call_args.args[1]
        assert condition.startswith("t.`hk_video` = s.`hk_video`")

    def test_empty_keys_raise(self, setup):
        source, _, _, _ = setup
        with pytest.raises(ValueError, match="At least one key column"):
            tr.load_satellite_incremental(source, [], MagicMock())

    def test_errors_are_propagated(self, setup):
        source, changed, _, _ = setup
        changed.isEmpty.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            tr.load_satellite_incremental(source, "hk_video", MagicMock())


# =====================================================
# load_satellite_reload_date
# =====================================================

class TestLoadSatelliteReloadDate:
    @pytest.fixture
    def setup(self, silver_globals, no_spark_columns):
        source = MagicMock(name="source_df")
        source.withColumn.return_value = source
        reload_df = (
            source.join.return_value.withColumns.return_value.drop.return_value.select.return_value
        )
        table = MagicMock(name="delta_table")

        with patch(f"{MOD}.DeltaTable") as delta, patch(f"{MOD}.fs.get_scd2_closes") as closes, \
                patch(f"{MOD}.fs.assert_schema") as assert_schema:
            delta.forName.return_value = table
            yield source, reload_df, table, closes, assert_schema

    def test_empty_source_does_nothing(self, setup):
        source, _, table, closes, _ = setup
        source.isEmpty.return_value = True

        tr.load_satellite_reload_date(source, "videos", ["hk_video"], MagicMock(), SAT_VIDEO_SCHEMA)

        closes.assert_not_called()
        table.alias.assert_not_called()
        table.delete.assert_not_called()

    def test_merges_deletes_and_appends(self, setup):
        source, reload_df, table, closes, assert_schema = setup
        source.isEmpty.return_value = False
        date = MagicMock()

        tr.load_satellite_reload_date(source, "videos", ["hk_video"], date, SAT_VIDEO_SCHEMA)

        closes.assert_called_once_with("videos", table, date)
        source.join.assert_called_once_with(closes.return_value, on=["hk_video"], how="left")
        source.join.return_value.withColumns.return_value.drop.assert_called_once_with("next_val")
        source.join.return_value.withColumns.return_value.drop.return_value.select.assert_called_once_with(
            SAT_VIDEO_SCHEMA.fieldNames()
        )
        assert_schema.assert_called_once_with(reload_df, SAT_VIDEO_SCHEMA)

        update = table.alias.return_value.merge.return_value.whenMatchedUpdate
        assert update.call_args.kwargs["set"] == {
            "valid_to": "r.valid_to",
            "is_current": "r.valid_to IS NULL",
            "hash_diff": "r.hash_diff",
        }
        update.return_value.execute.assert_called_once_with()

        table.delete.assert_called_once()
        reload_df.write.format.assert_called_once_with("delta")
        reload_df.write.format.return_value.mode.assert_called_once_with("append")
        _writer_chain(reload_df).assert_called_once_with("silver.yt.sat_x")

    def test_schema_mismatch_stops_before_any_write(self, setup):
        source, reload_df, table, _, assert_schema = setup
        source.isEmpty.return_value = False
        assert_schema.side_effect = ValueError("bad schema")

        with pytest.raises(ValueError, match="bad schema"):
            tr.load_satellite_reload_date(source, "videos", ["hk_video"], MagicMock(), SAT_VIDEO_SCHEMA)

        table.alias.assert_not_called()
        table.delete.assert_not_called()
        reload_df.write.format.assert_not_called()
