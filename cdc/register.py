import json
import os
import sys
import time
from string import Template

import requests

path = sys.argv[1]
base = os.environ["KAFKA_CONNECT_URL"].rstrip("/")

with open(path, encoding="utf-8") as f:
    text = Template(f.read()).substitute(os.environ)  # упадёт, если переменной нет

spec = json.loads(text)
name = spec["name"]

r = requests.put(f"{base}/connectors/{name}/config", json=spec["config"], timeout=30)
print("PUT", name, "->", r.status_code)   # тело ответа НЕ печатаем: там пароль
if r.status_code >= 400:
    print(r.json().get("message", "")[:500])
    r.raise_for_status()

# статус появляется не сразу, ждём до 20 секунд
for _ in range(20):
    s = requests.get(f"{base}/connectors/{name}/status", timeout=30).json()
    if "connector" in s:
        print(name, "->", s["connector"]["state"], [t["state"] for t in s.get("tasks", [])])
        break
    time.sleep(1)
else:
    print("статус пока недоступен, проверьте в Kafka UI")