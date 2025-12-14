import time
import urllib.request

url = "http://prefect-server:4200/api/health"

while True:
    try:
        urllib.request.urlopen(url, timeout=2).read()
        print("prefect api ready")
        break
    except Exception as e:
        print("waiting for prefect api...", e)
        time.sleep(2)
