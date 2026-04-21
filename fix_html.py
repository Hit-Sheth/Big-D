import re

html_path = "web/index.html"
with open(html_path, "r", encoding="utf-8") as f:
    content = f.read()

# Wrap all canvases in a responsive container div
pattern = r'<canvas id="([^"]+)"></canvas>'
replacement = r'<div style="position: relative; flex-grow: 1; min-height: 0; width: 100%;"><canvas id="\1"></canvas></div>'

new_content = re.sub(pattern, replacement, content)

with open(html_path, "w", encoding="utf-8") as f:
    f.write(new_content)

print("Canvas tags wrapped successfully!")
