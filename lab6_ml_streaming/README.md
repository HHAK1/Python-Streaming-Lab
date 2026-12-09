# Machine Learning in Streaming

Can a model flag a fraudulent payment using only information available when it arrives? This lab fits a logistic regression on earlier payments, replays later payments through Kafka, and scores each in Spark. The source is the assigned ULB credit-card dataset. It has 284,807 records over roughly two days, with 492 frauds.

[Original assignment](https://github.com/nourbenali/Machine-Learning-in-Streaming/tree/34a60a268e12fbc10006d1818dd21404ebad92b8) · [Dataset](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud) · [Code](app.py) · [Results and hourly output](evidence/results.json) · [Frozen model](evidence/model.json)

## Reproduce

After the [shared setup](../streaming_runtime/README.md), download the original ZIP and run from the repository root.

```bash
curl -fL --retry 3 https://www.kaggle.com/api/v1/datasets/download/mlg-ulb/creditcardfraud -o creditcard.zip
python -m streaming_runtime.run ml --run fraud1 --data creditcard.zip
```

The raw CSV SHA-256 is `76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89`. The original dataset and transaction-level labels stay out of version control.

## 1. Inference

The split follows elapsed time. Payments at the same second stay together. The scaler and class-weighted model use only the 170,882 training rows (360 frauds). The decision threshold maximizes F1 on the following 56,963 validation rows (57 frauds). The last 56,962 rows (75 frauds) form the test stream. Features are V1–V28 and Amount. The Kafka payload carries no fraud label. Spark applies the frozen model in SQL to each event and writes its score, decision and Kafka offset. A separate local label file is read only during evaluation.

| Actual outcome | Flagged | Passed |
| --- | ---: | ---: |
| Fraud | 50 | 25 |
| Ordinary payment | 4 | 56,883 |

Of 54 alerts, 50 corresponded to fraud (92.6% precision). The model found 50 of the 75 frauds (66.7% recall). Average precision was 0.745 against a fraud prevalence of 0.132%. The verifier matched every event to its held-out label and compared the Spark score with scikit-learn's offline score. The class-weighted score is used for ranking. Its numerical value is not a calibrated probability of fraud.

## 2. Unusual amounts

An independent event-level rule flags an amount above the training 99.5th percentile, 1,454.43 (the unrounded threshold is used in code). It flagged 238 held-out transactions. An unusually large purchase and a fraud prediction describe different things and both fields are retained.

## 3. Drift

A second streaming query aggregates mean score, fraction of positive decisions and fraction of high amounts by elapsed event hour. The alert threshold is three standard deviations of training-hour mean scores from the overall training mean. None of the eight observed test-hour groups crossed it. The first and last hours can be partial. A short evaluation with zero alerts cannot establish long-term stability or rule out a change in the relationship between the inputs and fraud. In operation, inspect alert volumes and input changes, then check precision and recall once labels arrive before changing the threshold or retraining.
