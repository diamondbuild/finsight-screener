"""Inject data.json into template.html -> self-contained index.html."""
import json
import os

BASE = os.path.dirname(os.path.abspath(__file__))

with open(os.path.join(BASE, "data.json"), encoding="utf-8") as f:
    data = f.read()
with open(os.path.join(BASE, "template.html"), encoding="utf-8") as f:
    tpl = f.read()

assert "__DATA_JSON__" in tpl, "placeholder missing"
# escape "</script" sequences that could break out of the script tag
data = data.replace("</", "<\\/")
out = tpl.replace("__DATA_JSON__", data)

path = os.path.join(BASE, "index.html")
with open(path, "w", encoding="utf-8") as f:
    f.write(out)
print(f"wrote {path} ({os.path.getsize(path) / 1e6:.2f} MB)")