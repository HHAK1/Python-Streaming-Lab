"""Run from the root of the submission repository."""
import argparse
import importlib
import re
from pathlib import Path
from .core import ROOT, create_topics, load, publish, save

MODULES = {"intro":"lab4_spark_streaming", "advanced":"lab5_advanced_spark",
           "ml":"lab6_ml_streaming", "quality":"extra_kafka_data_quality"}


def main():
    parser = argparse.ArgumentParser(description="Publish the course data, run each streaming query and check its results.")
    parser.add_argument("lab", choices=MODULES)
    parser.add_argument("--run", required=True, help="Fresh identifier for a new experiment. Reuse it to resume.")
    parser.add_argument("--mode", choices=["demo","publish","consume","follow","verify"], default="demo")
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--output-root", type=Path, default=ROOT / ".lab-runs")
    parser.add_argument("--data", type=Path, help="ML only: the Kaggle CSV or its original single-file ZIP.")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,40}", args.run):
        parser.error("--run must be up to 41 lowercase letters, digits or hyphens.")
    args.topic = f"psl-{args.run}-{args.lab}"
    args.folder = args.output_root.resolve() / args.run / args.lab
    module = importlib.import_module(MODULES[args.lab] + ".app")
    manifest = args.folder / "input.json"
    if args.mode in ("demo","publish"):
        if args.lab == "ml" and (not args.data or not args.data.is_file()):
            parser.error("--data must point to the assigned Kaggle CSV or ZIP.")
        if args.folder.exists():
            parser.error("Use --mode consume or verify to resume, or choose a fresh --run.")
        args.folder.mkdir(parents=True)
        records, details = module.input_records(args)
        names = [args.topic]
        if args.lab == "quality":
            names += [args.topic + "-valid", args.topic + "-invalid"]
        create_topics(args.broker, names)
        count = publish(args.broker, args.topic, records)
        save(manifest, {"topic":args.topic,"published":count,**details})
        print(f"Published {count} records to {args.topic}", flush=True)
    elif not manifest.is_file():
        parser.error("Publish a fresh run first.")
    if args.mode in ("demo","consume","follow"):
        module.consume(args)
    if args.mode in ("demo","verify"):
        save(args.folder / "results.json", module.verify(args, load(manifest)))
        print(f"PASS {args.lab}: {args.folder / 'results.json'}")

if __name__ == "__main__":
    main()
