"""AWS Glue job: quality step of the NYC taxi pipeline (code lives in src/pipeline)."""

from pipeline.glue_entry import main

main("quality")
