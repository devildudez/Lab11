from pathlib import Path

import pandas as pd
import pytest

from chaos_framework import ChaosFramework
from resilient_pipeline import ResilientDataPipeline


class TestChaosEngineering:
    def setup_method(self):
        self.pipeline = ResilientDataPipeline(use_localstack=True)
        self.chaos = self.pipeline.chaos

    def test_network_latency_experiment(self):
        assert self.chaos.network_latency(
            duration=0,
            latency_ms=100,
        )
        assert self.chaos.experiments_log[-1]["type"] == "NETWORK_LATENCY"

    def test_service_failure_experiment(self):
        assert self.chaos.service_failure(
            "S3",
            failure_duration=0,
        )
        assert self.chaos.experiments_log[-1]["type"] == "SERVICE_FAILURE"

    def test_data_corruption_can_be_enabled_and_stopped(self):
        original_upload = self.pipeline.client.upload_csv_to_s3

        assert self.chaos.data_corruption(probability=1.0)
        assert self.pipeline.client.upload_csv_to_s3 != original_upload

        self.chaos.stop_data_corruption()
        assert self.pipeline.client.upload_csv_to_s3 == original_upload

    def test_sample_data_has_required_columns(self):
        data = self.pipeline.generate_sample_data(5)

        assert len(data) == 5
        assert {
            "transaction_id",
            "customer_id",
            "amount",
            "department",
        }.issubset(data.columns)

    def test_pipeline_runs_with_chaos_enabled(self):
        result = self.pipeline.run_resilient_pipeline(
            enable_chaos=True
        )
        assert result

    def test_retry_records_each_attempt(self):
        data = self.pipeline.generate_sample_data(2)
        attempts_before = self.pipeline.retry_count

        result = self.pipeline.upload_with_retry(
            data,
            "missing-test-bucket",
            "retry-test.csv",
            max_retries=2,
        )

        assert result is False
        assert self.pipeline.retry_count - attempts_before == 2

    def test_circuit_breaker_opens_after_three_failures(self):
        def failing_operation():
            raise RuntimeError("Test failure")

        for _ in range(3):
            with pytest.raises(RuntimeError):
                self.pipeline.process_with_circuit_breaker(
                    failing_operation
                )

        assert self.pipeline.process_with_circuit_breaker(
            failing_operation
        ) is None

    def test_report_is_created(self):
        self.chaos.log_experiment(
            "TEST",
            "Test report entry",
            True,
        )

        report = self.chaos.generate_report()

        assert report is not None
        assert report["total_experiments"] >= 1
        assert Path("chaos_report.json").exists()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])