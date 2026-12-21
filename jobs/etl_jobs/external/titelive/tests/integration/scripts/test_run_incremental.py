"""Tests for run_incremental script."""

import sys
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import pytest

# Mock http_tools before importing TiteliveClient
sys.modules["http_tools"] = Mock()
sys.modules["http_tools.clients"] = Mock()
sys.modules["http_tools.rate_limiters"] = Mock()

from config import MAX_SEARCH_RESULTS, TiteliveCategory  # noqa: E402
from src.scripts.run_incremental import (  # noqa: E402
    _format_date_for_api,
    run_incremental,
)


class TestFormatDateForApi:
    """Tests for _format_date_for_api function."""

    def test_converts_valid_date(self):
        """Test conversion of valid date from YYYY-MM-DD to DD/MM/YYYY."""
        result = _format_date_for_api("2024-10-15")
        assert result == "15/10/2024"

    def test_converts_date_with_leading_zeros(self):
        """Test conversion with leading zeros."""
        result = _format_date_for_api("2024-01-05")
        assert result == "05/01/2024"

    def test_converts_december_date(self):
        """Test conversion of December date."""
        result = _format_date_for_api("2024-12-31")
        assert result == "31/12/2024"

    def test_raises_error_for_invalid_format(self):
        """Test that invalid date format raises ValueError."""
        with pytest.raises(ValueError, match="Invalid date format"):
            _format_date_for_api("15/10/2024")

    def test_raises_error_for_invalid_date(self):
        """Test that invalid date raises ValueError."""
        with pytest.raises(ValueError, match="Invalid date format"):
            _format_date_for_api("2024-13-01")  # Invalid month

    def test_raises_error_for_empty_string(self):
        """Test that empty string raises ValueError."""
        with pytest.raises(ValueError):
            _format_date_for_api("")


class TestRunIncremental:
    """Tests for run_incremental function."""

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_processes_single_date_single_base(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test processing with sliding window for a single base."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        # Mock last sync date (2 days ago for paper only)
        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch(
                "src.scripts.run_incremental.extract_gencods_from_search_response"
            ) as mock_extract,
            patch("src.scripts.run_incremental.process_eans_batch") as mock_process,
            patch("src.scripts.run_incremental.insert_dataframe") as mock_insert,
            patch(
                "src.scripts.run_incremental.get_destination_table_schema"
            ) as mock_schema,
            patch("src.scripts.run_incremental.deduplicate_table_by_ean") as mock_dedup,
        ):
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")

            def get_last_sync(client, table, base, provider_ids=None):
                if base == TiteliveCategory.PAPER.value:
                    return two_days_ago
                return None  # Music has no sync history

            mock_last_sync.side_effect = get_last_sync

            # Mock API responses - with window_days=7 (default)
            # last_sync_date = 2 days ago
            # Window: [2 days ago - 7, 2 days ago] = 8 days total
            # Each date needs: 1 metadata call + 1 page call = 16 total calls
            # Return enough responses for all dates
            mock_api_client.search_by_date.return_value = {
                "nbreponses": 5,
                "result": [{"id": 1, "article": {"1": {"gencod": "123"}}}] * 5,
            }

            # Mock gencod extraction and EAN processing
            mock_extract.return_value = (
                ["123"],
                {
                    "filtered_count": 0,
                    "filtered_samples": [],
                    "no_date_count": 0,
                    "total_articles": 1,
                },
            )
            mock_process.return_value = [
                {
                    "ean": "123",
                    "json_raw": '{"test": "data"}',
                    "status": "processed",
                }
            ]

            mock_schema.return_value = []

            # Mock truncate query and deduplication
            mock_bq_client.query.return_value.result.return_value = None

            with (
                patch("src.scripts.run_incremental.count_table_rows") as mock_count,
                patch(
                    "src.scripts.run_incremental.get_status_breakdown"
                ) as mock_status,
                patch(
                    "src.scripts.run_incremental.get_images_status_breakdown"
                ) as mock_img_status,
                patch(
                    "src.scripts.run_incremental.get_sample_eans_by_status"
                ) as mock_sample,
            ):
                mock_count.return_value = 100
                mock_status.return_value = {"processed": 100}
                mock_img_status.return_value = {"NULL": 100}
                mock_sample.return_value = []

                run_incremental(
                    target_table="project.dataset.target", project_id="test-project"
                )

                # Should have called search_by_date multiple times (8 days worth)
                assert mock_api_client.search_by_date.call_count >= 8
                # Should have inserted data
                mock_insert.assert_called()
                # Should have deduplicated
                mock_dedup.assert_called_once()

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_processes_multiple_dates_both_bases(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test processing multiple dates for both paper and music bases."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        # Mock last sync dates (3 days ago for both)
        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch(
                "src.scripts.run_incremental.get_destination_table_schema"
            ) as mock_schema,
            patch("src.scripts.run_incremental.count_table_rows") as mock_count,
            patch("src.scripts.run_incremental.get_status_breakdown") as mock_status,
            patch(
                "src.scripts.run_incremental.get_images_status_breakdown"
            ) as mock_img,
            patch(
                "src.scripts.run_incremental.get_sample_eans_by_status"
            ) as mock_sample,
        ):
            three_days_ago = (datetime.now() - timedelta(days=3)).strftime("%Y-%m-%d")
            mock_last_sync.return_value = three_days_ago

            # Mock API responses (empty results)
            mock_api_client.search_by_date.return_value = {"nbreponses": 0}
            mock_schema.return_value = []
            mock_count.return_value = 0
            mock_status.return_value = {}
            mock_img.return_value = {"NULL": 0}
            mock_sample.return_value = []

            # Mock truncate query
            mock_bq_client.query.return_value.result.return_value = None

            run_incremental(
                target_table="project.dataset.target", project_id="test-project"
            )

            # Should have called search_by_date for both bases across 2 dates
            # (2 dates * 2 bases = 4 calls)
            assert mock_api_client.search_by_date.call_count >= 4

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_raises_error_when_exceeds_api_limit(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test that ValueError is raised when total results exceed API limit."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync:
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")
            mock_last_sync.return_value = two_days_ago

            # Mock API response with too many results
            mock_api_client.search_by_date.return_value = {
                "nbreponses": MAX_SEARCH_RESULTS + 100
            }

            # Mock truncate query
            mock_bq_client.query.return_value.result.return_value = None

            with pytest.raises(ValueError, match="exceeds API limit"):
                run_incremental(
                    target_table="project.dataset.target", project_id="test-project"
                )

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_handles_empty_results(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test handling when API returns no results."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch("src.scripts.run_incremental.insert_dataframe") as mock_insert,
            patch("src.scripts.run_incremental.count_table_rows") as mock_count,
            patch("src.scripts.run_incremental.get_status_breakdown") as mock_status,
            patch(
                "src.scripts.run_incremental.get_images_status_breakdown"
            ) as mock_img,
            patch(
                "src.scripts.run_incremental.get_sample_eans_by_status"
            ) as mock_sample,
        ):
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")
            mock_last_sync.return_value = two_days_ago

            # Mock API response with no results
            mock_api_client.search_by_date.return_value = {"nbreponses": 0}
            mock_count.return_value = 0
            mock_status.return_value = {}
            mock_img.return_value = {"NULL": 0}
            mock_sample.return_value = []

            # Mock truncate query
            mock_bq_client.query.return_value.result.return_value = None

            run_incremental(
                target_table="project.dataset.target", project_id="test-project"
            )

            # Should not insert any data
            mock_insert.assert_not_called()

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_splits_by_price_when_codegtl_exceeds_limit(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test that price range split is used when codegtl split exceeds API limit."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch(
                "src.scripts.run_incremental.extract_gencods_from_search_response"
            ) as mock_extract,
            patch("src.scripts.run_incremental.process_eans_batch") as mock_process,
            patch("src.scripts.run_incremental.count_table_rows") as mock_count,
            patch("src.scripts.run_incremental.get_status_breakdown") as mock_status,
            patch(
                "src.scripts.run_incremental.get_images_status_breakdown"
            ) as mock_img,
            patch(
                "src.scripts.run_incremental.get_sample_eans_by_status"
            ) as mock_sample,
            patch(
                "src.scripts.run_incremental.get_destination_table_schema"
            ) as mock_schema,
        ):
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")
            mock_last_sync.return_value = two_days_ago

            # Create a custom side effect to handle different calls
            call_count = [0]

            def search_by_date_side_effect(*args, **kwargs):
                call_count[0] += 1
                # Initial search calls that need dispo legend
                if kwargs.get("codegtl") is None and kwargs.get("dispo") is None:
                    if call_count[0] <= 1:  # First initial search exceeds limit
                        return {
                            "nbreponses": MAX_SEARCH_RESULTS + 100,
                            "dispo": {1: "Dispo 1", 2: "Dispo 2"},
                        }
                    elif call_count[0] <= 4:  # Other initial searches are normal
                        return {"nbreponses": 100}
                # Dispo split calls
                elif kwargs.get("codegtl") is None and kwargs.get("dispo") is not None:
                    if call_count[0] <= 3:  # dispo split calls
                        return {"nbreponses": MAX_SEARCH_RESULTS + 100}
                    return {"nbreponses": 100}
                # CodeGTL split calls without price_range
                elif (
                    kwargs.get("codegtl") is not None
                    and kwargs.get("price_range") is None
                ):
                    return {"nbreponses": MAX_SEARCH_RESULTS + 50}  # Still exceeds
                # Price range calls - should be within limit
                elif kwargs.get("price_range") is not None:
                    return {"nbreponses": 3000}  # Within limit
                # Default for pagination or other calls
                return {"result": [{"id": 1, "article": {"1": {"gencod": "123"}}}]}

            mock_api_client.search_by_date.side_effect = search_by_date_side_effect

            mock_count.return_value = 0
            mock_status.return_value = {}
            mock_img.return_value = {"NULL": 0}
            mock_sample.return_value = []
            mock_schema.return_value = []

            mock_extract.return_value = (
                ["123"],
                {
                    "filtered_count": 0,
                    "filtered_samples": [],
                    "no_date_count": 0,
                    "total_articles": 1,
                },
            )
            mock_process.return_value = [
                {
                    "ean": "123",
                    "json_raw": '{"test": "data"}',
                    "status": "processed",
                }
            ]

            # Mock truncate query
            mock_bq_client.query.return_value.result.return_value = None

            run_incremental(
                target_table="project.dataset.target",
                project_id="test-project",
                window_days=1,  # Only 1 day to reduce complexity
            )

            # Verify that search_by_date was called with price_range parameter
            # for the price split attempts
            price_range_calls = [
                call
                for call in mock_api_client.search_by_date.call_args_list
                if "price_range" in call[1] and call[1]["price_range"] is not None
            ]
            # Should have made multiple price range calls
            # (16 codegtl x 6 price ranges per codegtl for at least 1 dispo)
            assert (
                len(price_range_calls) >= 6
            ), f"Expected at least 6 price range calls, got {len(price_range_calls)}"
            # Verify that at least one price_range call was made
            assert any(
                "price_range" in call[1]
                for call in mock_api_client.search_by_date.call_args_list
            )

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_handles_pagination(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test that pagination works correctly."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch(
                "src.scripts.run_incremental.extract_gencods_from_search_response"
            ) as mock_extract,
            patch("src.scripts.run_incremental.process_eans_batch") as mock_process,
            patch(
                "src.scripts.run_incremental.get_destination_table_schema"
            ) as mock_schema,
            patch(
                "src.scripts.run_incremental.calculate_total_pages"
            ) as mock_calc_pages,
        ):
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")

            def get_last_sync(client, table, base, provider_ids=None):
                if base == TiteliveCategory.PAPER.value:
                    return two_days_ago
                return None

            mock_last_sync.side_effect = get_last_sync

            # Mock 250 results requiring 3 pages (120 per page)
            # 2 days to process, each with 1 metadata + 3 pages = 8 total calls
            api_call_count = [0]

            def search_by_date_side_effect(*args, **kwargs):
                api_call_count[0] += 1
                if kwargs.get("results_per_page") == 0:
                    # Metadata call
                    return {"nbreponses": 250}
                else:
                    # Page call
                    return {"result": [{"id": 1, "article": {"1": {"gencod": "123"}}}]}

            mock_api_client.search_by_date.side_effect = search_by_date_side_effect
            mock_calc_pages.return_value = 3  # 3 pages

            # Mock gencod extraction and EAN processing
            mock_extract.return_value = (
                ["123"],
                {
                    "filtered_count": 0,
                    "filtered_samples": [],
                    "no_date_count": 0,
                    "total_articles": 1,
                },
            )
            mock_process.return_value = [
                {
                    "ean": "123",
                    "json_raw": '{"test": "data"}',
                    "status": "processed",
                }
            ]
            mock_schema.return_value = []

            # Mock truncate query
            mock_bq_client.query.return_value.result.return_value = None

            with (
                patch("src.scripts.run_incremental.count_table_rows") as mock_count,
                patch(
                    "src.scripts.run_incremental.get_status_breakdown"
                ) as mock_status,
                patch(
                    "src.scripts.run_incremental.get_images_status_breakdown"
                ) as mock_img,
                patch(
                    "src.scripts.run_incremental.get_sample_eans_by_status"
                ) as mock_sample,
            ):
                mock_count.return_value = 100
                mock_status.return_value = {"processed": 100}
                mock_img.return_value = {"NULL": 100}
                mock_sample.return_value = []

                run_incremental(
                    target_table="project.dataset.target",
                    results_per_page=120,
                    project_id="test-project",
                )

                # Should have called search_by_date:
                # 2 dates x (1 metadata + 3 pages) = 8 calls
                assert api_call_count[0] == 8

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_handles_no_dates_to_process(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test when all bases have no sync history."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync:
            # Mock no sync history for all bases
            mock_last_sync.return_value = None

            run_incremental(
                target_table="project.dataset.target", project_id="test-project"
            )

            # Should not call API
            mock_api_client.search_by_date.assert_not_called()

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_handles_api_errors_per_page(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test that errors on individual pages are logged but processing continues."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch(
                "src.scripts.run_incremental.extract_gencods_from_search_response"
            ) as mock_extract,
            patch("src.scripts.run_incremental.process_eans_batch") as mock_process,
            patch(
                "src.scripts.run_incremental.get_destination_table_schema"
            ) as mock_schema,
            patch(
                "src.scripts.run_incremental.calculate_total_pages"
            ) as mock_calc_pages,
        ):
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")

            def get_last_sync(client, table, base, provider_ids=None):
                if base == TiteliveCategory.PAPER.value:
                    return two_days_ago
                return None

            mock_last_sync.side_effect = get_last_sync

            # With window_days=7, processes 8 dates, each with metadata + 2 pages
            # We'll make the first page of day 1 fail
            api_call_count = [0]

            def search_by_date_side_effect(*args, **kwargs):
                api_call_count[0] += 1
                page = kwargs.get("page", 1)
                if page == 1 and "results_per_page" not in kwargs:
                    # Metadata call (initial request without results_per_page)
                    return {"nbreponses": 200}
                elif api_call_count[0] == 2:
                    # First page of day 1 fails
                    raise Exception("API error")
                else:
                    # Other pages succeed
                    return {"result": [{"id": 1, "article": {"1": {"gencod": "123"}}}]}

            mock_api_client.search_by_date.side_effect = search_by_date_side_effect
            mock_calc_pages.return_value = 2

            # Mock gencod extraction and EAN processing
            mock_extract.return_value = (
                ["123"],
                {
                    "filtered_count": 0,
                    "filtered_samples": [],
                    "no_date_count": 0,
                    "total_articles": 1,
                },
            )
            mock_process.return_value = [
                {
                    "ean": "123",
                    "json_raw": '{"test": "data"}',
                    "status": "processed",
                }
            ]
            mock_schema.return_value = []

            # Mock truncate query
            mock_bq_client.query.return_value.result.return_value = None

            with (
                patch("src.scripts.run_incremental.count_table_rows") as mock_count,
                patch(
                    "src.scripts.run_incremental.get_status_breakdown"
                ) as mock_status,
                patch(
                    "src.scripts.run_incremental.get_images_status_breakdown"
                ) as mock_img,
                patch(
                    "src.scripts.run_incremental.get_sample_eans_by_status"
                ) as mock_sample,
            ):
                mock_count.return_value = 100
                mock_status.return_value = {"processed": 100}
                mock_img.return_value = {"NULL": 100}
                mock_sample.return_value = []

                # Should not raise exception, just log and continue
                run_incremental(
                    target_table="project.dataset.target", project_id="test-project"
                )

                # Should have tried all pages across 8 dates despite error
                # 8 dates x (1 metadata + 2 pages) = 24 calls total
                assert api_call_count[0] == 24

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_truncates_table_before_processing(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test that table is truncated before processing."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch("src.scripts.run_incremental.count_table_rows") as mock_count,
            patch("src.scripts.run_incremental.get_status_breakdown") as mock_status,
            patch(
                "src.scripts.run_incremental.get_images_status_breakdown"
            ) as mock_img,
            patch(
                "src.scripts.run_incremental.get_sample_eans_by_status"
            ) as mock_sample,
        ):
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")
            mock_last_sync.return_value = two_days_ago
            mock_count.return_value = 0
            mock_status.return_value = {}
            mock_img.return_value = {"NULL": 0}
            mock_sample.return_value = []

            # Mock API response with no results
            mock_api_client.search_by_date.return_value = {"nbreponses": 0}

            # Mock truncate query
            mock_query = Mock()
            mock_bq_client.query.return_value = mock_query
            mock_query.result.return_value = None

            run_incremental(
                target_table="project.dataset.target", project_id="test-project"
            )

            # Should have called truncate
            assert any(
                "TRUNCATE TABLE" in str(call)
                for call in mock_bq_client.query.call_args_list
            )

    @patch("src.scripts.run_incremental.TiteliveClient")
    @patch("src.scripts.run_incremental.TokenManager")
    @patch("src.scripts.run_incremental.bigquery.Client")
    def test_adds_required_fields_to_dataframe(
        self, mock_bq_class, mock_token_class, mock_client_class
    ):
        """Test that required schema fields are added to transformed data."""
        mock_bq_client = Mock()
        mock_bq_class.return_value = mock_bq_client
        mock_api_client = Mock()
        mock_client_class.return_value = mock_api_client

        with (
            patch("src.scripts.run_incremental.get_last_sync_date") as mock_last_sync,
            patch(
                "src.scripts.run_incremental.extract_gencods_from_search_response"
            ) as mock_extract,
            patch("src.scripts.run_incremental.process_eans_batch") as mock_process,
            patch("src.scripts.run_incremental.insert_dataframe") as mock_insert,
            patch(
                "src.scripts.run_incremental.get_destination_table_schema"
            ) as mock_schema,
            patch("src.scripts.run_incremental.count_table_rows") as mock_count,
            patch("src.scripts.run_incremental.get_status_breakdown") as mock_status,
            patch(
                "src.scripts.run_incremental.get_images_status_breakdown"
            ) as mock_img,
            patch(
                "src.scripts.run_incremental.get_sample_eans_by_status"
            ) as mock_sample,
        ):
            two_days_ago = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")

            def get_last_sync(client, table, base, provider_ids=None):
                if base == TiteliveCategory.PAPER.value:
                    return two_days_ago
                return None

            mock_last_sync.side_effect = get_last_sync
            mock_count.return_value = 100
            mock_status.return_value = {"processed": 100}
            mock_img.return_value = {"NULL": 100}
            mock_sample.return_value = []

            # Mock API responses - with window_days=7, processes 8 dates
            # Return enough responses for all dates
            mock_api_client.search_by_date.return_value = {
                "nbreponses": 1,
                "result": [{"id": 1, "article": {"1": {"gencod": "123"}}}],
            }

            # Mock gencod extraction and EAN processing
            mock_extract.return_value = (
                ["123"],
                {
                    "filtered_count": 0,
                    "filtered_samples": [],
                    "no_date_count": 0,
                    "total_articles": 1,
                },
            )
            mock_process.return_value = [
                {
                    "ean": "123",
                    "json_raw": '{"test": "data"}',
                    "status": "processed",
                }
            ]
            mock_schema.return_value = []

            # Mock truncate query
            mock_bq_client.query.return_value.result.return_value = None

            run_incremental(
                target_table="project.dataset.target", project_id="test-project"
            )

            # Check that insert was called with dataframe containing required fields
            mock_insert.assert_called()
            inserted_df = mock_insert.call_args[0][2]  # Third argument is the dataframe

            assert "processed_at" in inserted_df.columns
            assert "batch_number" in inserted_df.columns
            assert "images_download_status" in inserted_df.columns
            assert "images_download_processed_at" in inserted_df.columns
            assert "recto_image_uuid" in inserted_df.columns
            assert "verso_image_uuid" in inserted_df.columns
