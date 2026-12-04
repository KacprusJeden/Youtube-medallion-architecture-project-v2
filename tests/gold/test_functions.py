from unittest.mock import MagicMock, patch

import pytest

from youtube_channel_analytics_medallion.gold import functions as fg

MOD = "youtube_channel_analytics_medallion.gold.functions"


def _column_mock() -> MagicMock:
    """MagicMock does not implement ordering operators by default; Column does."""
    column = MagicMock(name="column")
    for op in ("__lt__", "__le__", "__gt__", "__ge__"):
        setattr(column, op, MagicMock(return_value=MagicMock()))
    return column


@pytest.fixture
def col_mock():
    """Replace pyspark `col`/`broadcast` (they need a live SparkContext) with mocks."""
    column = _column_mock()
    with patch(f"{MOD}.col", return_value=column), patch(f"{MOD}.broadcast") as broadcast:
        broadcast.side_effect = lambda df: ("broadcast", df)
        yield column


def _aliases(column: MagicMock) -> list[str]:
    return [c.args[0] for c in column.alias.call_args_list]


# =====================================================
# get_date_of_data
# =====================================================

class TestGetDateOfData:
    def test_with_value_uses_to_date(self):
        with patch(f"{MOD}.to_date") as to_date, patch(f"{MOD}.lit") as lit, patch(f"{MOD}.expr") as expr:
            result = fg.get_date_of_data("2026-11-02")

        lit.assert_called_once_with("2026-11-02")
        to_date.assert_called_once_with(lit.return_value, "yyyy-MM-dd")
        expr.assert_not_called()
        assert result is to_date.return_value

    @pytest.mark.parametrize("value", [None, ""])
    def test_without_value_uses_current_date(self, value):
        with patch(f"{MOD}.to_date") as to_date, patch(f"{MOD}.expr") as expr:
            result = fg.get_date_of_data(value)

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

        assert fg.ensure_table_exists(spark, "gold.yt.t") is exists
        spark.catalog.tableExists.assert_called_once_with("gold.yt.t")

    def test_exception_returns_false(self):
        spark = MagicMock()
        spark.catalog.tableExists.side_effect = RuntimeError("boom")

        assert fg.ensure_table_exists(spark, "t") is False


# =====================================================
# get_channels
# =====================================================

class TestGetChannels:
    EXPECTED_ALIASES = [
        "ch_valid_from", "ch_valid_to", "channel_name", "channel_publish_date",
        "channel_view_count", "channel_subscrb_count", "channel_hidden_subscrb_count",
    ]

    def test_projects_and_renames_columns(self, col_mock):
        sat = MagicMock()
        fg.get_channels(sat, "full")

        assert _aliases(col_mock) == self.EXPECTED_ALIASES
        sat.select.assert_called_once()

    @pytest.mark.parametrize("mode", ["full", "reload"])
    def test_full_and_reload_are_unfiltered_and_broadcast(self, col_mock, mode):
        sat = MagicMock()
        ch = sat.select.return_value

        result = fg.get_channels(sat, mode)

        ch.filter.assert_not_called()
        assert result == ("broadcast", ch)

    def test_incremental_keeps_only_open_rows(self, col_mock):
        sat = MagicMock()
        ch = sat.select.return_value

        result = fg.get_channels(sat, "incremental")

        col_mock.isNull.assert_called_once_with()
        ch.filter.assert_called_once_with(col_mock.isNull.return_value)
        assert result == ("broadcast", ch.filter.return_value)

    def test_reload_date_keeps_rows_valid_on_date(self, col_mock):
        sat = MagicMock()
        ch = sat.select.return_value
        date = MagicMock()

        result = fg.get_channels(sat, "reload_date", date)

        col_mock.__le__.assert_called_once_with(date)
        col_mock.__ge__.assert_called_once_with(date)
        ch.filter.assert_called_once()
        assert result == ("broadcast", ch.filter.return_value)


# =====================================================
# get_videos
# =====================================================

class TestGetVideos:
    EXPECTED_ALIASES = [
        "vid_valid_from", "vid_valid_to", "video_publish_date", "video_title", "video_description",
        "video_category_id", "video_duration", "video_caption", "video_dflt_language",
        "video_dflt_audio_language", "video_view_count", "video_like_count",
        "video_favorite_count", "video_comment_count",
    ]

    def test_projects_and_renames_columns(self, col_mock):
        fg.get_videos(MagicMock(), MagicMock(), "full")
        assert _aliases(col_mock) == self.EXPECTED_ALIASES

    def test_semi_joins_with_link_on_video_key(self, col_mock):
        sat, link = MagicMock(), MagicMock()
        vid = sat.select.return_value

        result = fg.get_videos(sat, link, "full")

        vid.alias.assert_called_once_with("s")
        link.alias.assert_called_once_with("l")
        join = vid.alias.return_value.join
        assert join.call_args.args == (link.alias.return_value,)
        assert join.call_args.kwargs["how"] == "semi"
        assert result is join.return_value

    @pytest.mark.parametrize("mode", ["full", "reload"])
    def test_full_and_reload_are_unfiltered(self, col_mock, mode):
        sat = MagicMock()
        fg.get_videos(sat, MagicMock(), mode)
        sat.select.return_value.filter.assert_not_called()

    def test_incremental_keeps_only_open_rows_before_join(self, col_mock):
        sat = MagicMock()
        filtered = sat.select.return_value.filter.return_value

        fg.get_videos(sat, MagicMock(), "incremental")

        sat.select.return_value.filter.assert_called_once_with(col_mock.isNull.return_value)
        filtered.alias.assert_called_once_with("s")

    def test_reload_date_filters_by_date_before_join(self, col_mock):
        sat = MagicMock()
        filtered = sat.select.return_value.filter.return_value
        date = MagicMock()

        fg.get_videos(sat, MagicMock(), "reload_date", date)

        col_mock.__le__.assert_called_once_with(date)
        col_mock.__ge__.assert_called_once_with(date)
        filtered.alias.assert_called_once_with("s")


# =====================================================
# get_comments
# =====================================================

class TestGetComments:
    EXPECTED_ALIASES = ["com_valid_from", "com_valid_to", "is_public", "can_reply"]

    def test_renames_columns(self, col_mock):
        fg.get_comments(MagicMock(), MagicMock(), "full")
        assert _aliases(col_mock) == self.EXPECTED_ALIASES

    def test_semi_joins_with_link_on_comment_and_video(self, col_mock):
        sat, link = MagicMock(), MagicMock()
        cm = sat.select.return_value

        result = fg.get_comments(sat, link, "full")

        cm.alias.assert_called_once_with("s")
        link.alias.assert_called_once_with("l")
        join = cm.alias.return_value.join
        assert join.call_args.kwargs["how"] == "semi"
        assert result is join.return_value

    @pytest.mark.parametrize("mode", ["full", "reload"])
    def test_full_and_reload_are_unfiltered(self, col_mock, mode):
        sat = MagicMock()
        fg.get_comments(sat, MagicMock(), mode)
        sat.select.return_value.filter.assert_not_called()

    def test_incremental_keeps_only_open_rows(self, col_mock):
        sat = MagicMock()
        fg.get_comments(sat, MagicMock(), "incremental")
        sat.select.return_value.filter.assert_called_once_with(col_mock.isNull.return_value)

    def test_reload_date_filters_by_date(self, col_mock):
        sat = MagicMock()
        date = MagicMock()

        fg.get_comments(sat, MagicMock(), "reload_date", date)

        col_mock.__le__.assert_called_once_with(date)
        col_mock.__ge__.assert_called_once_with(date)
        sat.select.return_value.filter.assert_called_once()


# =====================================================
# get_scd2_closes
# =====================================================

class TestGetScd2Closes:
    def test_groups_by_gold_keys_and_caches(self):
        table = MagicMock()
        filtered = table.toDF.return_value.filter.return_value
        grouped = filtered.groupBy.return_value

        with patch(f"{MOD}.col", return_value=_column_mock()), patch(f"{MOD}.min") as min_:
            result = fg.get_scd2_closes(table, MagicMock())

        filtered.groupBy.assert_called_once_with("hk_comment", "hk_video", "hk_channel")
        min_.assert_called_once_with("valid_from")
        min_.return_value.alias.assert_called_once_with("next_val")
        grouped.agg.assert_called_once_with(min_.return_value.alias.return_value)
        assert result is grouped.agg.return_value.cache.return_value

    def test_spark_errors_are_propagated(self):
        table = MagicMock()
        table.toDF.side_effect = RuntimeError("boom")

        with patch(f"{MOD}.col", return_value=_column_mock()):
            with pytest.raises(RuntimeError, match="boom"):
                fg.get_scd2_closes(table, MagicMock())
