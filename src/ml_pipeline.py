# >> ===========================================================================
# >> PROJECT A - BIG DATA | FILE 4 of 4 in the pipeline: MACHINE LEARNING (MLlib)
# >> ===========================================================================
# >> Goal: an "expected goals" (xG) model. For every shot, predict the
# >> probability that it becomes a goal, from where and how it was taken.
# >>
# >> How the original works:
# >>   shots -> label (goal = 1) + distance to goal -> one-hot encode play
# >>   pattern and shot type -> VectorAssembler -> LogisticRegression
# >>   -> random 80/20 split -> AUC, accuracy, F1.
# >>
# >> THE BIG PROBLEM (main thing we fix, plan item A-M4, Days 4-5):
# >>   The features include "shot_statsbomb_xg", which is StatsBomb's own
# >>   answer to the very question we are asking. The model mostly copies it,
# >>   so the high AUC is borrowed, not learned. This is "target leakage".
# >>   The repo's own docs/limitations.md admits it.
# >>
# >> Our version:
# >>   - Remove shot_statsbomb_xg from the features; use it only as a
# >>     BENCHMARK to compare against at the end.
# >>   - Add geometry: distance AND shot angle (how wide the goal looks),
# >>     body part, under pressure, first time, set piece type.
# >>   - Split by MATCH, not by random shot, so shots from the same match are
# >>     never in both train and test (another, smaller leak).
# >>   - Compare LogisticRegression vs RandomForest vs GBT with CrossValidator.
# >>   - Report calibration and Brier score: for xG, "a 0.3 shot scores 30% of
# >>     the time" matters more than accuracy, because ~90% of shots miss
# >>     (accuracy of "always miss" would already be ~90%).
# >> ===========================================================================
"""
MLlib model: predict whether a shot becomes a goal.

Trains a logistic-regression classifier on the ingested shot events using
StatsBomb expected-goals (xG), distance to goal, and the play pattern / shot
type as features, then reports evaluation metrics (AUC, accuracy, F1).

Run (after ingestion has written ./output/events):
    python src/ml_pipeline.py --events-path ./output/events

Feature engineering is split into a pure transformation (`add_label_and_distance`)
so it can be unit-tested without training a model (see tests/test_ml.py).
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger("ml_pipeline")

# StatsBomb pitch is 120x80; the goal centre is at (120, 40).
GOAL_X, GOAL_Y = 120.0, 40.0
# >> In the pandas->Spark route, location arrives as the TEXT "[x, y]", so a
# >> regular expression pulls out the two numbers. When we read raw JSON with
# >> Spark, location is a real array and we can use location[0], location[1].
LOCATION_RE = r"\[([0-9.]+), ([0-9.]+)\]"


def get_spark(app_name: str = "soccer-spark-analysis") -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def add_label_and_distance(events: DataFrame) -> DataFrame:
    """Filter to shots and derive the label + distance-to-goal feature.

    label = 1.0 if the shot was a goal, else 0.0.
    distance_to_goal is parsed from the StatsBomb `location` string "[x, y]".
    """
    shots = events.filter(F.col("type") == "Shot")
    shots = shots.withColumn(
        "label", F.when(F.col("shot_outcome") == "Goal", 1.0).otherwise(0.0)
    )
    shots = shots.withColumn(
        "shot_x", F.regexp_extract(F.col("location"), LOCATION_RE, 1).cast("double")
    ).withColumn(
        "shot_y", F.regexp_extract(F.col("location"), LOCATION_RE, 2).cast("double")
    )
    # >> Pythagoras: distance = sqrt((120 - x)^2 + (40 - y)^2) in pitch units
    # >> (StatsBomb pitch is 120 x 80 yards). Closer shots score more often.
    # >> We will add the ANGLE too: a shot from the corner flag is close but
    # >> sees almost none of the goal.
    return shots.withColumn(
        "distance_to_goal",
        F.sqrt(
            F.pow(F.lit(GOAL_X) - F.col("shot_x"), 2)
            + F.pow(F.lit(GOAL_Y) - F.col("shot_y"), 2)
        ),
    )


def build_pipeline() -> Pipeline:
    """Assemble the feature + logistic-regression pipeline."""
    # >> An MLlib Pipeline chains steps so the same steps run on train and
    # >> test data:
    # >>   StringIndexer  text category -> number ("Open Play" -> 0.0, ...)
    # >>   OneHotEncoder  number -> 0/1 vector (no fake order between categories)
    # >>   VectorAssembler all features -> one "features" vector column
    # >>   LogisticRegression the classifier
    # >> handleInvalid="keep" sends unseen categories to an extra bucket
    # >> instead of crashing.
    play_idx = StringIndexer(
        inputCol="play_pattern", outputCol="play_pattern_idx", handleInvalid="keep"
    )
    type_idx = StringIndexer(
        inputCol="shot_type", outputCol="shot_type_idx", handleInvalid="keep"
    )
    encoder = OneHotEncoder(
        inputCols=["play_pattern_idx", "shot_type_idx"],
        outputCols=["play_pattern_oh", "shot_type_oh"],
        handleInvalid="keep",
    )
    # >> !!! LEAKAGE IS HERE: "shot_statsbomb_xg" is a feature. Our version
    # >> deletes it from this list and adds shot_angle, body part, etc.
    assembler = VectorAssembler(
        inputCols=["shot_statsbomb_xg", "distance_to_goal",
                   "play_pattern_oh", "shot_type_oh"],
        outputCol="features",
        handleInvalid="skip",
    )
    lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=20)
    return Pipeline(stages=[play_idx, type_idx, encoder, assembler, lr])


def train_and_evaluate(shots: DataFrame, seed: int = 42):
    """Split, train, and return (model, metrics dict)."""
    data = (
        shots.select("label", "shot_statsbomb_xg", "distance_to_goal",
                     "play_pattern", "shot_type")
        .na.fill({"shot_statsbomb_xg": 0.0})
        .filter(F.col("distance_to_goal").isNotNull())
    )
    # >> randomSplit mixes shots from the same match into train AND test.
    # >> Our version splits by match_id (e.g. 80% of matches for training),
    # >> and seed=42 keeps the split the same on every run.
    train, test = data.randomSplit([0.8, 0.2], seed=seed)
    model = build_pipeline().fit(train)
    preds = model.transform(test)

    # >> AUC (area under the ROC curve): 0.5 = random guessing, 1.0 = perfect
    # >> ranking of goals above misses. Accuracy and F1 look at hard yes/no
    # >> predictions; with ~10% goals they are less meaningful than AUC,
    # >> log-loss and Brier score (we add the last two).
    auc = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    ).evaluate(preds)
    accuracy = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy",
    ).evaluate(preds)
    f1 = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1",
    ).evaluate(preds)

    metrics = {
        "train_rows": train.count(),
        "test_rows": test.count(),
        "auc": round(auc, 3),
        "accuracy": round(accuracy, 3),
        "f1": round(f1, 3),
    }
    return model, metrics


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--events-path", default="./output/events",
                   help="Path to the events dataset written by ingestion.")
    p.add_argument("--format", dest="fmt", default="parquet",
                   choices=["parquet", "delta"], help="Input format.")
    p.add_argument("--model-output", default=None,
                   help="Optional path to save the fitted pipeline model.")
    p.add_argument("--log-level", default="INFO",
                   choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    spark = get_spark()
    events = spark.read.format(args.fmt).load(args.events_path)
    shots = add_label_and_distance(events)
    logger.info("Shots: %d (goals: %d)",
                shots.count(), shots.filter(F.col("label") == 1.0).count())

    model, metrics = train_and_evaluate(shots)
    logger.info("Shot-to-goal model metrics: %s", metrics)

    if args.model_output:
        model.write().overwrite().save(args.model_output)
        logger.info("Saved model to %s", args.model_output)

    logger.info("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
