"""AWS Glue job: ingest step of the NYC taxi pipeline (code lives in src/pipeline)."""

from pipeline.glue_entry import main

main("ingest")
