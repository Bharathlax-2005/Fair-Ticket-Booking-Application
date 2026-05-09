import httpx

base = "http://localhost:8000"
routes = [
    ("/", 200),
    ("/style.css", 200),
    ("/app.js", 200),
    ("/admin", 200),
    ("/admin/style.css", 200),
    ("/admin/dashboard.js", 200),
    ("/api/health", 200),
    ("/api/stats", 200),
]

all_ok = True
for url, expected in routes:
    r = httpx.get(base + url, follow_redirects=True)
    status = "OK" if r.status_code == expected else f"FAIL (got {r.status_code})"
    if r.status_code != expected:
        all_ok = False
    size = f"  [{len(r.content)} bytes]" if r.status_code == 200 else ""
    print(f"  {r.status_code}  {url}{size}  {status}")

print()
print("All routes OK!" if all_ok else "Some routes FAILED!")
