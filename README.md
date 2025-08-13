
# spark-excel-overlay

A tiny overlay app that demonstrates **two minimal features on top of** `com.crealytics:spark-excel`:

1. **Header normalization**: convert Excel headers to `snake_case` (default) or `lowerCamel`.
2. **Empty cell policy**: treat empty cells as `null` or replace with a default value.

These are implemented as **post-read DataFrame transforms**, so they stay close to the library without forking it.

## Quickstart

```bash
sbt package

# Run (Spark must be available; for local dev, this uses local[*])
SPARK_OPTS="--master local[*]"
spark-submit $SPARK_OPTS   --packages com.crealytics:spark-excel_2.12:3.5.1_0.20.4   --class com.thd.excel.ExcelIngestApp   target/scala-2.12/spark-excel-overlay_2.12-0.1.0.jar   /path/to/file.xlsx --sheet Sheet1 --header snake_case --empty asNull
```

## Options
- `--sheet <name>`: sheet name
- `--header <snake_case|lowerCamel|none>`: header normalization strategy
- `--empty <asNull|default:<v>>`: empty cell policy

## Why this repo?
Use it as a **minimal overlay** to compare against the base library in your `/compare-repos` tool.
