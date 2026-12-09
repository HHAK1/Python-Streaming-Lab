"""Chronological training, label-free streaming inference, anomaly flags and hourly drift."""
import hashlib
import json
import zipfile
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, confusion_matrix, precision_recall_curve
from sklearn.preprocessing import StandardScaler
from streaming_runtime.core import check, files, json_rows, kafka_stream, load, run_queries, save, snapshots, spark_session

FEATURES = [f"V{i}" for i in range(1, 29)] + ["Amount"]


def read_ledger(path):
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            members = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            check(len(members) == 1, "Expected exactly one ledger CSV in the archive")
            with archive.open(members[0]) as data:
                digest = hashlib.file_digest(data, "sha256").hexdigest()
            with archive.open(members[0]) as data:
                frame = pd.read_csv(data)
    else:
        with path.open("rb") as data:
            digest = hashlib.file_digest(data, "sha256").hexdigest()
        frame = pd.read_csv(path)
    cols = ["Time", *FEATURES, "Class"]
    check(set(cols).issubset(frame) and np.isfinite(frame[cols]).all().all(), "Missing or non-finite fields")
    check(set(frame.Class) == {0, 1} and frame.Time.min() >= 0, "Invalid time or fraud label")
    return frame.assign(event_id=np.arange(len(frame))).sort_values(["Time", "event_id"]), digest


def input_records(args):
    frame, digest = read_ledger(args.data)
    t1, t2 = [float(frame.Time.iloc[int(len(frame) * share)]) for share in (.60, .80)]
    train, dev, test = frame[frame.Time < t1], frame[(frame.Time >= t1) & (frame.Time < t2)], frame[frame.Time >= t2]
    scaler = StandardScaler().fit(train[FEATURES])
    model = LogisticRegression(class_weight="balanced", max_iter=500, random_state=42)
    model.fit(scaler.transform(train[FEATURES]), train.Class)
    def score(data):
        return model.predict_proba(scaler.transform(data[FEATURES]))[:, 1]
    precision, recall, thresholds = precision_recall_curve(dev.Class, score(dev))
    f1 = 2 * precision[:-1] * recall[:-1] / np.maximum(precision[:-1] + recall[:-1], 1e-15)
    threshold_idx = np.flatnonzero(f1 == f1.max())[-1]
    train_risk = pd.Series(score(train), index=train.index)
    hourly = train_risk.groupby((train.Time // 3600).astype(int)).mean()
    frozen = {"features": FEATURES, "mean": scaler.mean_.tolist(), "scale": scaler.scale_.tolist(),
              "coef": model.coef_[0].tolist(), "intercept": float(model.intercept_[0]),
              "decision_threshold": float(thresholds[threshold_idx]), "amount_p995": float(train.Amount.quantile(.995)),
              "mean_train_risk": float(train_risk.mean()), "sd_train_hourly_means": float(hourly.std(ddof=1)),
              "validation_f1_at_threshold": float(f1[threshold_idx]), "validation_starts_at_second": t1,
              "test_starts_at_second": t2, "split_rows": [len(s) for s in (train, dev, test)],
              "split_frauds": [int(s.Class.sum()) for s in (train, dev, test)]}
    save(args.folder / "model.json", frozen)
    test[["event_id", "Class"]].assign(offline_probability=score(test)).to_csv(args.folder / "truth.csv", index=False)
    fields = ["event_id", "Time", *FEATURES]
    events = (json.dumps(dict(zip(fields, row)), separators=(",", ":"), allow_nan=False).encode()
              for row in test[fields].itertuples(index=False, name=None))
    return events, {"csv_sha256": digest, "source_rows": len(frame), "split_rows": frozen["split_rows"]}


def consume(args):
    model = load(args.folder / "model.json")
    spark = spark_session("Individual lab: streaming fraud detection")
    try:
        raw = kafka_stream(spark, args, 12000)
        schema = ", ".join(["event_id LONG", "Time DOUBLE", *(f"{name} DOUBLE" for name in model["features"])])
        events = raw.select("offset", F.from_json(F.col("value").cast("string"), schema).alias("event")).select("offset", "event.*")
        invalid_value = F.exists(F.array("Time", *model["features"]), lambda x: x.isNull() | F.isnan(x) | (F.abs(x) == float("inf")))
        valid = F.col("event_id").isNotNull() & (F.col("Time") >= 0) & ~invalid_value
        margin = F.lit(model["intercept"])
        for name, mean, scale, weight in zip(model["features"], model["mean"], model["scale"], model["coef"]):
            margin = margin + (F.col(name) - mean) / scale * weight
        clipped = F.greatest(F.lit(-40.), F.least(F.lit(40.), margin))
        scores = (events.withColumn("status", F.when(valid, "scored").otherwise("invalid_features"))
                  .withColumn("hour", F.floor(F.col("Time") / 3600))
                  .withColumn("probability", F.when(valid, 1 / (1 + F.exp(-clipped))))
                  .withColumn("prediction", (F.col("probability") >= model["decision_threshold"]).cast("int"))
                  .withColumn("amount_anomaly", F.when(valid, F.col("Amount") > model["amount_p995"]))
                  .select("offset", "event_id", "Time", "hour", "Amount", "status", "probability", "prediction", "amount_anomaly"))
        hourly = (scores.where("status = 'scored'").groupBy("hour")
                  .agg(F.count("*").alias("n"), F.avg("probability").alias("mean_risk"),
                       F.avg("prediction").alias("positive_rate"), F.avg(F.col("amount_anomaly").cast("int")).alias("anomaly_rate"))
                  .withColumn("mean_risk_shift", F.col("mean_risk") - model["mean_train_risk"])
                  .withColumn("drift_alert", F.abs("mean_risk_shift") > 3 * model["sd_train_hourly_means"]))
        run_queries(args, [("predictions", files(scores, args.folder / "predictions")),
                           ("hourly_drift", snapshots(hourly, args.folder / "hourly", "complete"))])
    finally:
        spark.stop()


def verify(args, manifest):
    model = load(args.folder / "model.json")
    scores = pd.DataFrame(json_rows(args.folder / "predictions"))
    truth = pd.read_csv(args.folder / "truth.csv")
    merged = scores.merge(truth, on="event_id", how="outer", validate="one_to_one", indicator=True)
    check(len(merged) == manifest["published"] and (merged._merge == "both").all()
          and merged.offset.nunique() == len(merged) and (merged.status == "scored").all(), "Event coverage mismatch")
    delta = (merged.probability - merged.offline_probability).abs().max()
    check(delta < 1e-8 and (merged.prediction == (merged.offline_probability >= model["decision_threshold"])).all()
          and (merged.amount_anomaly == (merged.Amount > model["amount_p995"])).all(), "Streaming scores disagree with offline reference")
    latest = sorted((args.folder / "hourly").glob("batch-*"))[-1]
    hourly = pd.DataFrame(json_rows(latest)).set_index("hour").sort_index()
    expected = merged.groupby("hour").agg(n=("event_id","size"), mean_risk=("probability","mean"),
                                          positive_rate=("prediction","mean"), anomaly_rate=("amount_anomaly","mean"))
    check(hourly.index.equals(expected.index) and np.allclose(hourly[expected.columns], expected, atol=1e-10),
          "Hourly counts or rates differ from the event-level output")
    flags = (expected.mean_risk - model["mean_train_risk"]).abs() > 3 * model["sd_train_hourly_means"]
    check((hourly.drift_alert == flags).all(), "Drift flags disagree with the reference")
    tn, fp, fn, tp = map(int, confusion_matrix(merged.Class, merged.prediction, labels=[0, 1]).ravel())
    return {"csv_sha256": manifest["csv_sha256"], "source_rows": manifest["source_rows"], "split_rows": model["split_rows"],
            "split_frauds": model["split_frauds"], "scored": len(merged), "true_positive": tp, "false_positive": fp,
            "false_negative": fn, "true_negative": tn, "precision": tp/max(1,tp+fp), "recall": tp/max(1,tp+fn),
            "average_precision": float(average_precision_score(merged.Class, merged.probability)),
            "fraud_prevalence": float(merged.Class.mean()), "amount_threshold": model["amount_p995"],
            "amount_anomalies": int(merged.amount_anomaly.sum()), "max_probability_error": float(delta),
            "hours_flagged": [int(h) for h in hourly.index[hourly.drift_alert]],
            "hours": hourly.reset_index().to_dict("records")}
