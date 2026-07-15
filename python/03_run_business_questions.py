"""
Run each of the 7 business-question queries in sql/business_questions.sql
against the Gold star schema and write results to reports/business_questions.md
"""
import re
import duckdb
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "data" / "olist.duckdb"
SQL_FILE = ROOT / "sql" / "business_questions.sql"
OUT = ROOT / "reports" / "business_questions.md"

con = duckdb.connect(str(DB), read_only=True)

sql_text = SQL_FILE.read_text()
# split on the "-- Qn:" headers
blocks = re.split(r"(?=-- Q\d:)", sql_text)
blocks = [b.strip() for b in blocks if b.strip().startswith("-- Q")]

lines = ["# Business Question Results\n"]

for block in blocks:
    header_line = block.splitlines()[0]
    title = header_line.replace("-- ", "")
    query = block[block.index("select"):] if "select" in block else block
    lines.append(f"## {title}\n")
    df = con.execute(query).fetchdf()
    lines.append(df.to_markdown(index=False))
    lines.append("")

OUT.write_text("\n".join(lines) + "\n")
print("\n".join(lines))
print(f"\nWritten to {OUT}")
