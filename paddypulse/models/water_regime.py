"""Water regime classifier.

XGBoost binary classifier predicting AWD vs CF per paddy from a sliding
90-day SAR feature window. Calibrated with Platt scaling so probabilities
are interpretable (we threshold at 0.5 in the asset, but Verra reviewers
sometimes want the raw P(AWD) too).

Training data: farmer-reported water management diaries from four
cohorts (Mars 2024, Mars 2025, Ebro 2024, PnP pilot Q1 2026), n ≈ 2,800
paddy-seasons, label noise estimated at ~6%.

Train::

    python -m paddypulse.models.water_regime --train \
        --train-csv s3://.../training.csv \
        --output s3://.../water_regime/v2.3.1-sha-7c4f9a.joblib

Inference is via ``WaterRegimeModel.predict_proba_awd(features)``.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar

import joblib
import numpy as np
import pandas as pd
from sklearn.calibration import CalibratedClassifierCV
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import GroupKFold
from xgboost import XGBClassifier

# Feature order. Train and infer must agree exactly; this list is the
# single source of truth.
FEATURE_COLUMNS: list[str] = [
    "vv_mean_db_90d",
    "vv_std_db_90d",
    "vv_dry_fraction",
    "vv_transitions",
    "vh_mean_db_90d",
    "doy",
    "lat",
]


@dataclass
class WaterRegimeModel:
    """Trained classifier wrapper.

    Wraps a CalibratedClassifierCV(XGBClassifier(...)) so we can carry
    along the version string and feature list for inference-side checks.
    """

    estimator: CalibratedClassifierCV | None = None
    version: str = "v2.3.1-sha-7c4f9a"
    trained_on: str = "2026-02-14"
    features: list[str] = field(default_factory=lambda: list(FEATURE_COLUMNS))

    AWD_LABEL: ClassVar[int] = 1
    CF_LABEL: ClassVar[int] = 0

    # ------------------------------------------------------------------
    # Inference
    # ------------------------------------------------------------------

    def predict_proba_awd(self, X: pd.DataFrame) -> np.ndarray:
        """Return P(AWD) for each paddy-row in X."""
        self._validate_features(X)
        if self.estimator is None:
            # Stub path — used when running without a real model artifact.
            # Returns a logistic of vv_dry_fraction so the rest of the
            # pipeline gets a plausible distribution.
            z = 6.0 * (X["vv_dry_fraction"] - 0.35).to_numpy()
            return 1.0 / (1.0 + np.exp(-z))
        proba = self.estimator.predict_proba(X[self.features].to_numpy())
        awd_col = list(self.estimator.classes_).index(self.AWD_LABEL)
        return proba[:, awd_col]

    def _validate_features(self, X: pd.DataFrame) -> None:
        missing = [c for c in self.features if c not in X.columns]
        if missing:
            raise ValueError(f"Missing feature columns: {missing}")

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def save(self, path: Path) -> None:
        joblib.dump(self, path, compress=3)

    @classmethod
    def load(cls, path: Path) -> "WaterRegimeModel":
        return joblib.load(path)

    @classmethod
    def load_stub(cls) -> "WaterRegimeModel":
        """Stub model for pipelines run without a checkpoint."""
        return cls(estimator=None)


# ---------------------------------------------------------------------------
# Training
# ---------------------------------------------------------------------------


def train(train_csv: Path, output: Path) -> None:
    """Train + calibrate + persist the model.

    Splits on ``cohort_id`` with GroupKFold so paddies from the same
    cohort never appear in both train and validation. Reports AUC and
    per-class precision/recall.
    """
    df = pd.read_csv(train_csv)
    X = df[FEATURE_COLUMNS].to_numpy()
    y = df["label_awd"].astype(int).to_numpy()
    groups = df["cohort_id"].to_numpy()

    base = XGBClassifier(
        n_estimators=400,
        max_depth=4,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        objective="binary:logistic",
        eval_metric="auc",
        tree_method="hist",
        random_state=42,
        n_jobs=-1,
    )

    cv = GroupKFold(n_splits=4)
    calibrated = CalibratedClassifierCV(base, cv=cv, method="sigmoid")
    calibrated.fit(X, y)

    # Out-of-fold metrics for the model card
    oof_auc_scores: list[float] = []
    for fold_train, fold_val in cv.split(X, y, groups):
        f = XGBClassifier(**base.get_params())
        f.fit(X[fold_train], y[fold_train])
        oof_auc_scores.append(
            roc_auc_score(y[fold_val], f.predict_proba(X[fold_val])[:, 1])
        )
    mean_auc = float(np.mean(oof_auc_scores))
    print(f"OOF AUC = {mean_auc:.4f} (folds = {oof_auc_scores})")
    print(classification_report(y, calibrated.predict(X), target_names=["CF", "AWD"]))

    model = WaterRegimeModel(estimator=calibrated)
    model.save(output)
    print(f"Saved → {output}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--train", action="store_true")
    parser.add_argument("--train-csv", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.train:
        if not args.train_csv or not args.output:
            parser.error("--train requires --train-csv and --output")
        train(args.train_csv, args.output)


if __name__ == "__main__":
    main()
