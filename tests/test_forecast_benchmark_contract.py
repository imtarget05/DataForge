import math
import unittest

from scripts.benchmark_forecast_features_inprocess import _measure, _summarize


class ForecastBenchmarkContractTests(unittest.TestCase):
    def test_summarize_uses_median_and_nearest_rank_p95(self):
        result = _summarize([float(value) for value in range(1, 21)], 1000)
        self.assertEqual(result['p50_ms'], 10.5)
        self.assertEqual(result['p95_ms'], 19.0)
        self.assertEqual(result['throughput_rows_s'], 95238.1)
        self.assertEqual(len(result['round_ms']), 20)

    def test_summary_rejects_empty_non_finite_or_non_positive_samples(self):
        invalid_samples = ([], [0.0], [-1.0], [math.nan], [math.inf])
        for samples in invalid_samples:
            with self.subTest(samples=samples), \
                    self.assertRaisesRegex(ValueError, 'invalid_benchmark_samples'):
                _summarize(samples, 1000)
        with self.assertRaisesRegex(ValueError, 'invalid_benchmark_samples'):
            _summarize([1.0], True)

    def test_measure_rejects_invalid_round_or_size_configuration(self):
        for args in ((20, 1, 0), (100, 0, 0), (100, 1, -1), (True, 1, 0)):
            with self.subTest(args=args), \
                    self.assertRaisesRegex(ValueError, 'invalid_benchmark_configuration'):
                _measure(*args)


if __name__ == '__main__':
    unittest.main()
