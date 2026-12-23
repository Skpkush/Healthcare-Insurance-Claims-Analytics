"""The logistic-regression fraud model as the analyses use it."""
import warnings

import joblib
import numpy as np
from sklearn.exceptions import InconsistentVersionWarning
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from _common import ROOT, SEED, query


def load_saved_model():
    """The saved v1 model. It was pickled with an older scikit-learn; 05 checks its scores."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", InconsistentVersionWarning)
        return joblib.load(ROOT / "ml" / "models" / "lr_balanced_fraud_detector_v1.joblib")


def new_model():
    """Same settings as the saved model."""
    return make_pipeline(
        StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=1000, random_state=SEED)
    )


def score_saved(artifact, features):
    return artifact["model"].predict_proba(artifact["scaler"].transform(features))[:, 1]


def logit(score):
    clipped = np.clip(score, 1e-6, 1 - 1e-6)
    return np.log(clipped / (1 - clipped)).reshape(-1, 1)


def train_features():
    return query("select * from marts.mart_provider_features order by provider_id").set_index("provider_id")


def test_queue():
    """Unlabelled Test providers, scored by the saved model and ranked by score x reimbursed.

    The model was trained with balanced class weights, so its raw score overstates the chance of a
    flag. flag_probability corrects that with a logistic fit of the training labels on the
    out-of-fold scores (Platt scaling).
    """
    artifact = load_saved_model()
    columns = artifact["feature_cols"]
    train = train_features()
    test = query(
        "select * from marts.mart_provider_scoring_features where sample_name = 'test' order by provider_id"
    ).set_index("provider_id")
    filled = test[columns].astype(float).fillna(train[columns].astype(float).median())
    test["model_score"] = score_saved(artifact, filled)
    calibrator = LogisticRegression(C=1e6).fit(logit(train.lr_oof_score.to_numpy()), train.label)
    train["flag_probability"] = calibrator.predict_proba(logit(train.lr_oof_score.to_numpy()))[:, 1]
    test["flag_probability"] = calibrator.predict_proba(logit(test.model_score.to_numpy()))[:, 1]
    for frame, score in ((train, "lr_oof_score"), (test, "model_score")):
        frame["priority_usd"] = frame[score] * frame.total_reimbursed
        frame["expected_flagged_usd"] = frame.flag_probability * frame.total_reimbursed
    return train, test.sort_values("priority_usd", ascending=False), artifact
