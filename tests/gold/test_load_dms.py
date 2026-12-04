from unittest.mock import MagicMock, patch

import pytest

from youtube_channel_analytics_medallion.gold import load_dms as dms

MOD = "youtube_channel_analytics_medallion.gold.load_dms"


def _column_mock() -> MagicMock:
    """MagicMock does not implement ordering operators by default; Column does."""
    column = MagicMock(name="column")
    for op in ("__lt__", "__le__", "__gt__", "__ge__"):
        setattr(column, op, MagicMock(return_value=MagicMock()))
    return column


@pytest.fixture
def F():
    """Replace `pyspark.sql.functions as F` (needs a live SparkContext) with a mock."""
    functions = MagicMock(name="F")
    functions.col.return_value = _column_mock()
    functions.coalesce.side_effect = lambda *args: _column_mock()  # compared with <= in _intervals_overlap
    with patch(f"{MOD}.F", functions):
        yield functions


@pytest.fixture
def gold_globals(monkeypatch):
    """load_dms.py keeps spark and the run date as module globals set in main()."""
    spark = MagicMock(name="spark")
    monkeypatch.setattr(dms, "spark", spark, raising=False)
    monkeypatch.setattr(dms, "_date_of_data", "2026-11-02", raising=False)
    return spark


def _aliases(mock: MagicMock) -> list[str]:
    return [c.args[0] for c in mock.alias.call_args_list]


# =====================================================
# truncate_table
# =====================================================

class TestTruncateTable:
    def test_truncates_existing_table(self):
        spark = MagicMock()
        with patch(f"{MOD}.fg.ensure_table_exists", return_value=True):
            dms.truncate_table(spark, dms.STATISTICS_TABLE)

        spark.sql.assert_called_once_with(f"TRUNCATE TABLE {dms.STATISTICS_TABLE}")

    def test_skips_missing_table(self):
        spark = MagicMock()
        with patch(f"{MOD}.fg.ensure_table_exists", return_value=False):
            dms.truncate_table(spark, dms.STATISTICS_TABLE)

        spark.sql.assert_not_called()


def test_table_names():
    assert dms.STATISTICS_TABLE == "gold.yt.youtube_statistics_obt"
    assert dms.NUM_STATISTICS_TABLE == "gold.yt.youtube_num_statistics_obt"


# =====================================================
# get_stg_silver_current
# =====================================================

class TestGetStgSilverCurrent:
    @pytest.fixture
    def run(self, F):
        channels, videos, comments = MagicMock(), MagicMock(), MagicMock()
        with patch(f"{MOD}.fs.get_hash_values") as hashed:
            stage = dms.get_stg_silver_current(channels, videos, comments)
        return stage, channels, videos, comments, hashed

    def test_inputs_are_aliased(self, run):
        _, channels, videos, comments, _ = run

        channels.alias.assert_called_once_with("ch")
        videos.alias.assert_called_once_with("vid")
        comments.alias.assert_called_once_with("com")

    def test_left_joins_channels_to_videos_to_comments(self, run):
        _, channels, videos, comments, _ = run

        first = channels.alias.return_value.join
        first.assert_called_once()
        assert first.call_args.args == (videos.alias.return_value,)
        assert first.call_args.kwargs["how"] == "left"

        second = first.return_value.join
        second.assert_called_once()
        assert second.call_args.args == (comments.alias.return_value,)
        assert second.call_args.kwargs["how"] == "left"

    def test_result_is_filtered_for_valid_intervals(self, run):
        stage, channels, *_ = run
        select = channels.alias.return_value.join.return_value.join.return_value.select

        select.return_value.filter.assert_called_once()
        assert stage is select.return_value.filter.return_value

    def test_validity_window_is_intersection_of_three_intervals(self, run, F):
        F.greatest.assert_called_once()
        assert len(F.greatest.call_args.args) == 3
        assert F.greatest.return_value.alias.call_args.args == ("valid_from",)

        # `valid_to` and `is_current` are both derived from `least` over the three valid_to columns
        assert F.least.call_count == 2
        assert all(len(c.args) == 3 for c in F.least.call_args_list)
        assert F.least.return_value.alias.call_args.args == ("valid_to",)
        F.least.return_value.isNull.assert_called_once_with()
        F.least.return_value.isNull.return_value.alias.assert_called_once_with("is_current")

    def test_hash_diff_is_built_from_normalised_names_and_comment(self, run):
        *_, hashed = run

        hashed.assert_called_once()
        assert len(hashed.call_args.args) == 3
        hashed.return_value.alias.assert_called_once_with("hash_diff")

    def test_comment_text_is_truncated_to_2000_chars(self, run, F):
        F.substring.assert_called_once()
        assert F.substring.call_args.args[1:] == (1, 2000)
        F.substring.return_value.alias.assert_called_once_with("comment_text")

    def test_open_ended_intervals_use_sentinel_dates(self, run, F):
        literals = [c.args[0] for c in F.lit.call_args_list]
        assert "9999-12-31" in literals
        assert "1900-01-01" in literals


# =====================================================
# load_youtube_statistics_incremental
# =====================================================

class TestLoadStatisticsIncremental:
    @pytest.fixture
    def setup(self, gold_globals, F):
        stage = MagicMock(name="stage")
        changed = stage.alias.return_value.join.return_value.filter.return_value.select.return_value
        table = MagicMock(name="gold_table")
        table.toDF.return_value.columns = ["hk_channel", "hash_diff"]

        with patch(f"{MOD}.DeltaTable") as delta:
            delta.forName.return_value = table
            yield stage, changed, table, delta

    def test_no_changes_skips_merge(self, setup):
        stage, changed, table, _ = setup
        changed.isEmpty.return_value = True

        dms.load_youtube_statistics_incremental(stage, "gold.yt.t")

        table.alias.assert_not_called()

    def test_compares_against_current_target_rows_on_all_keys(self, setup):
        stage, changed, table, delta = setup
        changed.isEmpty.return_value = True

        dms.load_youtube_statistics_incremental(stage, "gold.yt.t")

        delta.forName.assert_called_once_with(dms.spark, "gold.yt.t")
        join = stage.alias.return_value.join
        assert join.call_args.kwargs == {"on": ["hk_channel", "hk_video", "hk_comment"], "how": "left"}

    def test_changes_are_merged_with_expire_and_insert(self, setup):
        stage, changed, table, _ = setup
        changed.isEmpty.return_value = False
        expire, insert = MagicMock(name="expire"), MagicMock(name="insert")
        changed.withColumn.side_effect = [expire, insert]

        dms.load_youtube_statistics_incremental(stage, "gold.yt.t")

        expire.unionByName.assert_called_once_with(insert)

        merge = table.alias.return_value.merge
        condition = merge.call_args.args[1]
        for key in ("hk_channel", "hk_video", "hk_comment"):
            assert f"t.`{key}` IS NOT DISTINCT FROM s.`{key}`" in condition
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
            "hk_channel": "s.`hk_channel`",
            "hash_diff": "s.`hash_diff`",
        }
        not_matched.return_value.execute.assert_called_once_with()

    def test_errors_are_propagated(self, setup):
        stage, changed, *_ = setup
        changed.isEmpty.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            dms.load_youtube_statistics_incremental(stage, "gold.yt.t")


# =====================================================
# load_youtube_statistics_reload_date
# =====================================================

class TestLoadStatisticsReloadDate:
    @pytest.fixture
    def setup(self, gold_globals, F):
        stage = MagicMock(name="stage")
        reload_df = (
            stage.alias.return_value.join.return_value.withColumns.return_value.drop.return_value.select.return_value
        )
        table = MagicMock(name="gold_table")

        with patch(f"{MOD}.DeltaTable") as delta, patch(f"{MOD}.fg.get_scd2_closes") as closes:
            delta.forName.return_value = table
            yield stage, reload_df, table, closes

    def test_empty_stage_does_nothing(self, setup):
        stage, _, table, closes = setup
        stage.isEmpty.return_value = True

        dms.load_youtube_statistics_reload_date(stage, "gold.yt.t", MagicMock())

        closes.assert_not_called()
        table.alias.assert_not_called()
        table.delete.assert_not_called()

    def test_merges_deletes_run_date_and_appends(self, setup):
        stage, reload_df, table, closes = setup
        stage.isEmpty.return_value = False
        date = MagicMock()

        dms.load_youtube_statistics_reload_date(stage, "gold.yt.t", date)

        closes.assert_called_once_with(table, date)

        update = table.alias.return_value.merge.return_value.whenMatchedUpdate
        assert update.call_args.kwargs["set"] == {
            "valid_to": "r.valid_to",
            "is_current": "r.valid_to IS NULL",
        }
        update.return_value.execute.assert_called_once_with()

        table.delete.assert_called_once_with("valid_from = CAST('2026-11-02' AS DATE)")

        reload_df.write.format.assert_called_once_with("delta")
        mode = reload_df.write.format.return_value.mode
        mode.assert_called_once_with("append")
        mode.return_value.option.assert_called_once_with("mergeSchema", "false")
        mode.return_value.option.return_value.saveAsTable.assert_called_once_with("gold.yt.t")

    def test_delete_happens_before_append(self, setup):
        stage, reload_df, table, _ = setup
        stage.isEmpty.return_value = False
        order = MagicMock()
        order.attach_mock(table.delete, "delete")
        order.attach_mock(reload_df.write.format, "append")

        dms.load_youtube_statistics_reload_date(stage, "gold.yt.t", MagicMock())

        assert [c[0] for c in order.mock_calls[:2]] == ["delete", "append"]


# =====================================================
# load_youtube_statistics
# =====================================================

class TestLoadStatistics:
    @pytest.fixture
    def setup(self, gold_globals, F):
        stage = MagicMock(name="stage")
        yield stage, stage.select.return_value, F

    def test_projects_gold_columns_with_run_id(self, setup):
        stage, _, F = setup

        dms.load_youtube_statistics(stage, "gold.yt.t", "full", MagicMock(), "run-1")

        F.lit.assert_called_once_with("run-1")
        F.lit.return_value.alias.assert_called_once_with("run_id")
        columns = stage.select.call_args.args
        assert len(columns) == 26

    @pytest.mark.parametrize("mode", ["full", "reload"])
    def test_full_and_reload_overwrite_table(self, setup, mode):
        stage, selected, _ = setup

        with patch(f"{MOD}.load_youtube_statistics_reload_date") as reload_date, \
                patch(f"{MOD}.load_youtube_statistics_incremental") as incremental:
            dms.load_youtube_statistics(stage, "gold.yt.t", mode, MagicMock(), "run-1")

        selected.write.format.assert_called_once_with("delta")
        overwrite = selected.write.format.return_value.mode
        overwrite.assert_called_once_with("overwrite")
        overwrite.return_value.option.assert_called_once_with("overwriteSchema", "true")
        overwrite.return_value.option.return_value.saveAsTable.assert_called_once_with("gold.yt.t")
        reload_date.assert_not_called()
        incremental.assert_not_called()

    def test_reload_date_delegates(self, setup):
        stage, selected, _ = setup
        date = MagicMock()

        with patch(f"{MOD}.load_youtube_statistics_reload_date") as reload_date, \
                patch(f"{MOD}.load_youtube_statistics_incremental") as incremental:
            dms.load_youtube_statistics(stage, "gold.yt.t", "reload_date", date, "run-1")

        reload_date.assert_called_once_with(selected, "gold.yt.t", date)
        incremental.assert_not_called()
        selected.write.format.assert_not_called()

    def test_incremental_delegates(self, setup):
        stage, selected, _ = setup

        with patch(f"{MOD}.load_youtube_statistics_reload_date") as reload_date, \
                patch(f"{MOD}.load_youtube_statistics_incremental") as incremental:
            dms.load_youtube_statistics(stage, "gold.yt.t", "incremental", MagicMock(), "run-1")

        incremental.assert_called_once_with(selected, "gold.yt.t")
        reload_date.assert_not_called()
        selected.write.format.assert_not_called()


# =====================================================
# load_youtube_num_statistics
# =====================================================

class TestLoadNumStatistics:
    @pytest.fixture
    def setup(self, gold_globals, F):
        stage = MagicMock(name="stage")
        yield stage, stage.select.return_value, F

    def _assert_written(self, selected):
        selected.write.format.assert_called_once_with("delta")
        overwrite = selected.write.format.return_value.mode
        overwrite.assert_called_once_with("overwrite")
        replace = overwrite.return_value.option
        replace.assert_called_once_with("replaceWhere", "date_of_data = CAST('2026-11-02' AS DATE)")
        schema = replace.return_value.option
        schema.assert_called_once_with("overwriteSchema", "true")
        schema.return_value.saveAsTable.assert_called_once_with("gold.yt.num")

    @pytest.mark.parametrize("mode", ["incremental", "reload_date"])
    def test_uses_given_date_for_partition_column(self, setup, mode):
        stage, selected, F = setup
        date = MagicMock()

        dms.load_youtube_num_statistics(stage, "gold.yt.num", mode, date, "run-1")

        date.alias.assert_called_once_with("date_of_data")
        assert stage.select.call_args.args[0] is date.alias.return_value
        F.lit.assert_called_once_with("run-1")
        assert len(stage.select.call_args.args) == 15
        self._assert_written(selected)

    @pytest.mark.parametrize("mode", ["full", "reload"])
    def test_full_and_reload_use_valid_from_as_date(self, setup, mode):
        stage, selected, F = setup
        date = MagicMock()

        dms.load_youtube_num_statistics(stage, "gold.yt.num", mode, date, "run-1")

        date.alias.assert_not_called()
        F.col.assert_any_call("valid_from")
        assert stage.select.call_args.args[0] is F.col.return_value.alias.return_value
        assert F.col.return_value.alias.call_args_list[0].args == ("date_of_data",)
        self._assert_written(selected)
