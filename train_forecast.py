"""Train, evaluate and register a leakage-aware daily revenue forecaster."""
from __future__ import annotations

import hashlib
import argparse
import json
import os
from datetime import date, datetime
from numbers import Integral
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error

from daily_forecast_features import load_daily_revenue_features

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "fixtures/forecast_daily_revenue.csv"
ARTIFACTS = ROOT / "artifacts"
MODEL_NAME = "DataForgeDailyRevenue"
FEATURE_VERSION = "daily-revenue-lag-v1"
FEATURES = ["day_index", "day_of_week", "lag_7", "weekly_delta"]


def wape(actual: np.ndarray, predicted: np.ndarray) -> float:
    denominator = float(np.abs(actual).sum())
    if denominator == 0:
        raise ValueError("WAPE is undefined for zero total actual revenue")
    return float(np.abs(actual - predicted).sum() / denominator)


def feature_rows(frame: pd.DataFrame) -> pd.DataFrame:
    result = frame.copy()
    result["day_index"] = np.arange(len(result))
    result["day_of_week"] = pd.to_datetime(result.event_date).dt.dayofweek
    result["lag_1"] = result.revenue_cents.shift(1)
    result["lag_7"] = result.revenue_cents.shift(7)
    result["lag_14"] = result.revenue_cents.shift(14)
    result["weekly_delta"] = result["lag_7"] - result["lag_14"]
    result["rolling_mean_7"] = result.revenue_cents.shift(1).rolling(7).mean()
    return result.dropna().reset_index(drop=True)


def _holdout_points_for_dashboard(frame: pd.DataFrame, predictions) -> list[dict]:
    """Return bounded, rounded daily pairs for the deterministic fixture only."""
    values = np.asarray(predictions, dtype=float)
    if len(frame) != len(values) or not np.isfinite(values).all():
        raise ValueError('invalid_forecast_holdout_predictions')
    points = []
    for event_date, actual, forecast in zip(
            frame.event_date, frame.revenue_cents, values, strict=True):
        if (isinstance(actual, (bool, np.bool_)) or not isinstance(actual, Integral) or
                actual < 0 or actual > 2**63 - 1):
            raise ValueError('invalid_forecast_holdout_actual')
        points.append({
            'event_date': pd.Timestamp(event_date).date().isoformat(),
            'actual_revenue_cents': int(actual),
            'forecast_revenue_cents': int(round(float(forecast))),
        })
    return points


def _is_builtin_synthetic_fixture(*, input_frame, input_path, input_daily_rows,
                                  database_url) -> bool:
    return (input_frame is None and input_path is None and input_daily_rows is None and
            database_url is None)


def _daily_frame_from_snapshots(snapshots: list[dict]) -> pd.DataFrame:
    """Reject booking-grain snapshots until their daily label contract is approved."""
    del snapshots
    raise ValueError("booking_history_forecast_contract_unapproved")


def _frame_from_daily_rows(rows: list[dict]) -> pd.DataFrame:
    """Aggregate one currency into a chronological series without implicit FX."""
    if not isinstance(rows, list):
        raise ValueError("invalid_forecast_daily_rows")
    currencies = set()
    normalized_rows = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid_forecast_daily_rows")
        currency = row.get("currency_code") or "USD"
        if not isinstance(currency, str) or currency not in {"USD", "EUR"}:
            raise ValueError("invalid_forecast_currency")
        currencies.add(currency)
        raw_date = row.get("event_date")
        if isinstance(raw_date, datetime):
            raise ValueError("invalid_forecast_event_date")
        if isinstance(raw_date, date):
            event_date = raw_date.isoformat()
        elif isinstance(raw_date, str):
            try:
                parsed_date = date.fromisoformat(raw_date)
            except ValueError:
                raise ValueError("invalid_forecast_event_date") from None
            if parsed_date.isoformat() != raw_date:
                raise ValueError("invalid_forecast_event_date")
            event_date = raw_date
        else:
            raise ValueError("invalid_forecast_event_date")
        amount = row.get("revenue_cents")
        if (isinstance(amount, bool) or not isinstance(amount, Integral) or
                amount < 0 or amount > 2**63 - 1):
            raise ValueError("invalid_forecast_revenue_cents")
        normalized_rows.append((event_date, int(amount)))
    if len(currencies) > 1:
        raise ValueError("forecast_currency_selection_required")
    aggregated: dict[str, int] = {}
    for event_date, amount in normalized_rows:
        total = aggregated.get(event_date, 0) + amount
        if total > 2**63 - 1:
            raise ValueError("forecast_daily_revenue_overflow")
        aggregated[event_date] = total
    frame = pd.DataFrame(
        {"event_date": sorted(aggregated), "revenue_cents": [aggregated[d] for d in sorted(aggregated)]}
    )
    frame["event_date"] = pd.to_datetime(frame["event_date"])
    return frame.sort_values("event_date").reset_index(drop=True)


def _validate_forecast_currency_contract(frame: pd.DataFrame) -> None:
    """Reject multi-currency inputs when the serving contract has no selector."""
    if "currency_code" not in frame.columns:
        return
    values = frame["currency_code"]
    if values.isna().any() or not values.map(lambda value: isinstance(value, str)).all():
        raise ValueError("invalid_forecast_currency")
    currencies = set(values)
    if not currencies <= {"USD", "EUR"}:
        raise ValueError("invalid_forecast_currency")
    if len(currencies) > 1:
        raise ValueError("forecast_currency_selection_required")


def _prepare_forecast_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Validate daily labels before fitting any candidate model."""
    required = {"event_date", "revenue_cents"}
    if not isinstance(frame, pd.DataFrame) or not required <= set(frame.columns):
        raise ValueError("invalid_forecast_training_frame")
    _validate_forecast_currency_contract(frame)
    try:
        dates = pd.to_datetime(frame["event_date"], errors="coerce")
    except (TypeError, ValueError, OverflowError):
        raise ValueError("invalid_forecast_event_date") from None
    if dates.isna().any() or any(value != value.normalize() for value in dates):
        raise ValueError("invalid_forecast_event_date")
    amounts = frame["revenue_cents"]
    if not amounts.map(lambda value: not isinstance(value, (bool, np.bool_)) and
                       isinstance(value, Integral) and 0 <= value <= 2**63 - 1).all():
        raise ValueError("invalid_forecast_revenue_cents")
    if len(frame) < 30 or dates.duplicated().any():
        raise ValueError("invalid_forecast_training_frame")
    normalized = frame.copy()
    normalized["event_date"] = dates
    normalized["revenue_cents"] = amounts.astype("int64")
    return normalized.sort_values("event_date").reset_index(drop=True)


def main(
    input_frame: pd.DataFrame | None = None,
    input_path: Path | None = None,
    *,
    candidate_only: bool = True,
    artifacts_dir: Path | None = None,
    input_daily_rows: list[dict] | None = None,
    database_url: str | None = None,
    as_of=None,
    use_booking_history: bool = False,
) -> dict:
    if candidate_only is not True:
        raise RuntimeError("Direct promotion is disabled; use promote_forecast_candidate.py with approval")
    if use_booking_history:
        raise ValueError("booking_history_forecast_contract_unapproved")
    artifacts_dir = artifacts_dir or Path(os.environ.get("DATAFORGE_ARTIFACTS_DIR", str(ARTIFACTS)))

    feature_version = FEATURE_VERSION
    built_in_synthetic_fixture = _is_builtin_synthetic_fixture(
        input_frame=input_frame, input_path=input_path,
        input_daily_rows=input_daily_rows, database_url=database_url)
    if input_daily_rows is not None:
        frame = _frame_from_daily_rows(input_daily_rows)
        digest = hashlib.sha256(frame.to_csv(index=False, date_format="%Y-%m-%d").encode()).hexdigest()
        source_label = "canonical_daily_rows"
    elif database_url is not None:
        rows = load_daily_revenue_features(database_url, as_of)
        frame = _frame_from_daily_rows(rows)
        digest = hashlib.sha256(frame.to_csv(index=False, date_format="%Y-%m-%d").encode()).hexdigest()
        source_label = "canonical_database"
    else:
        frame = input_frame.copy() if input_frame is not None else pd.read_csv(input_path or DATA)
        digest = (
            hashlib.sha256((input_path or DATA).read_bytes()).hexdigest()
            if input_frame is None
            else hashlib.sha256(frame.to_csv(index=False, date_format="%Y-%m-%d").encode()).hexdigest()
        )
        source_label = "csv_fixture"
    frame = _prepare_forecast_frame(frame)
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    # MLflow belongs to the isolated forecast environment; keep importing this
    # module for pure feature construction possible in the Mage runtime.
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature

    features = feature_rows(frame)
    split = int(len(features) * 0.8)
    train, test = features.iloc[:split], features.iloc[split:]
    if train.event_date.max() >= test.event_date.min():
        raise ValueError("Chronological split overlaps")
    x_train, x_test = train[FEATURES], test[FEATURES]
    y_train, y_test = train.revenue_cents.to_numpy(), test.revenue_cents.to_numpy()

    # The seasonal-naive forecast uses only the observed value seven days prior.
    baseline = test.lag_7.to_numpy()
    model = LinearRegression()
    model.fit(x_train, y_train)
    predictions = model.predict(x_test)
    metrics = {
        "baseline_wape": wape(y_test, baseline),
        "candidate_wape": wape(y_test, predictions),
        "mae_cents": float(mean_absolute_error(y_test, predictions)),
        "rmse_cents": float(mean_squared_error(y_test, predictions) ** 0.5),
        "train_rows": int(len(train)),
        "test_rows": int(len(test)),
    }
    if metrics["candidate_wape"] >= metrics["baseline_wape"]:
        raise RuntimeError(f"Candidate did not beat seasonal naive; refusing registration: {metrics}")
    holdout_points = (_holdout_points_for_dashboard(test, predictions)
                      if built_in_synthetic_fixture else [])

    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", f"sqlite:///{artifacts_dir / 'mlflow.db'}")
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment("dataforge-daily-revenue")
    with mlflow.start_run(run_name="linear-regression-chronological") as run:
        mlflow.log_params(
            {
                "model": "LinearRegression",
                "holdout_fraction": 0.2,
                "feature_count": len(FEATURES),
                "dataset_sha256": digest,
                "source": source_label,
                "feature_version": feature_version,
                "use_booking_history": use_booking_history,
            }
        )
        mlflow.log_metrics(metrics)
        signature = infer_signature(x_train, model.predict(x_train))
        model_info = mlflow.sklearn.log_model(
            model,
            artifact_path="model",
            signature=signature,
            input_example=x_train.head(3),
            serialization_format="cloudpickle",
        )
        report_path = artifacts_dir / "forecast_metrics.json"
        report = {
            "run_id": run.info.run_id,
            "dataset_sha256": digest,
            "source": source_label,
            "feature_version": feature_version,
            "use_booking_history": use_booking_history,
            "train_end": train.event_date.max().date().isoformat(),
            "test_start": test.event_date.min().date().isoformat(),
            "metrics": metrics,
            "holdout_points_source": (
                "deterministic_synthetic_fixture" if built_in_synthetic_fixture else None),
            "holdout_predictions": holdout_points,
        }
        report_path.write_text(json.dumps(report, indent=2) + "\n")
        mlflow.log_artifact(str(report_path), artifact_path="reports")
        registered = mlflow.register_model(model_info.model_uri, MODEL_NAME)
        manifest = {
            **report,
            "model_name": MODEL_NAME,
            "model_version": registered.version,
            "model_uri": model_info.model_uri,
            "features": FEATURES,
            "feature_version": feature_version,
            "use_booking_history": use_booking_history,
            "tracking_uri": tracking_uri,
            "artifacts_dir": str(artifacts_dir.resolve()),
            "last_observed_date": frame.event_date.max().date().isoformat(),
            "next_day_index": int(len(frame)),
            "next_day_of_week": int((frame.event_date.max() + pd.Timedelta(days=1)).dayofweek),
            "promotion_status": "pending_approval" if candidate_only else "promoted",
        }
        candidate_dir = artifacts_dir / "candidates"
        candidate_dir.mkdir(parents=True, exist_ok=True)
        candidate_path = candidate_dir / f"{run.info.run_id}.json"
        manifest["candidate_path"] = str(candidate_path.resolve())
        candidate_path.write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path)
    parser.add_argument("--database-url", help="PostgreSQL URL to load canonical daily revenue features from")
    parser.add_argument("--as-of", help="Timezone-aware ISO-8601 cutoff for canonical feature load; defaults to now")
    parser.add_argument("--candidate-only", action="store_true", help="Explicitly retain candidate pending approval (the default)")
    parser.add_argument("--use-booking-history", action="store_true",
                        help="Deprecated; rejected until the daily forecast contract is approved")
    parser.add_argument("--artifacts-dir", type=Path)
    parser.set_defaults(candidate_only=True, use_booking_history=False)
    arguments = parser.parse_args()
    as_of = None
    if arguments.as_of:
        from datetime import datetime

        as_of = datetime.fromisoformat(arguments.as_of.replace("Z", "+00:00"))
        if as_of.tzinfo is None:
            parser.error("--as-of must include a timezone")
    main(
        input_path=arguments.input,
        database_url=arguments.database_url,
        as_of=as_of,
        candidate_only=arguments.candidate_only,
        artifacts_dir=arguments.artifacts_dir,
        use_booking_history=arguments.use_booking_history,
    )
