import redis

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

count = 0

for _ in r.scan_iter("lineitem:*"):
    count += 1

print(count)