"""
Render reports/REPORT.md to reports/REPORT.pdf with basic styling.
"""
import markdown
from pathlib import Path
from weasyprint import HTML

ROOT = Path(__file__).resolve().parent.parent
MD = ROOT / "reports" / "REPORT.md"
PDF = ROOT / "reports" / "REPORT.pdf"

html_body = markdown.markdown(
    MD.read_text(),
    extensions=["tables", "fenced_code"],
)

html = f"""
<!doctype html>
<html>
<head>
<meta charset="utf-8">
<style>
  @page {{ size: A4; margin: 2cm; }}
  body {{ font-family: 'DejaVu Sans', Arial, sans-serif; font-size: 10.5pt; line-height: 1.45; color: #1a1a1a; }}
  h1 {{ font-size: 19pt; border-bottom: 2px solid #333; padding-bottom: 6px; margin-top: 0; }}
  h2 {{ font-size: 14pt; margin-top: 22px; color: #1f3864; }}
  h3 {{ font-size: 12pt; margin-top: 16px; color: #2e5395; }}
  table {{ border-collapse: collapse; width: 100%; margin: 10px 0 16px 0; font-size: 9pt; }}
  th, td {{ border: 1px solid #999; padding: 4px 7px; text-align: left; }}
  th {{ background: #eef2f8; }}
  code, pre {{ font-family: 'DejaVu Sans Mono', monospace; font-size: 9pt; }}
  pre {{ background: #f5f5f5; padding: 8px; border-radius: 4px; white-space: pre-wrap; word-wrap: break-word; }}
  code {{ background: #f5f5f5; padding: 1px 4px; border-radius: 3px; }}
  hr {{ border: none; border-top: 1px solid #ccc; margin: 20px 0; }}
  img {{ max-width: 100%; border: 1px solid #ccc; margin: 10px 0; }}
</style>
</head>
<body>
{html_body}
</body>
</html>
"""

HTML(string=html, base_url=str(ROOT)).write_pdf(str(PDF))
print(f"Written {PDF}")
