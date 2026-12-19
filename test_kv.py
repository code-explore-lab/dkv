import requests

url = "http://127.0.0.1:9090"

# 新建 key：version=0 表示 key 不存在时创建
payload = {
    "key": "name",
    "value": "alice",
    "version": 0,
}
resp = requests.post(url + "/put", json=payload)
print("put:   ", resp.json())

# 查询
payload = {
    "key": "name",
}
resp = requests.post(url + "/get", json=payload)
print("get:   ", resp.json())
version = resp.json()["version"]

# 更新：带上次读到的 version
payload = {
    "key": "name",
    "value": "bob",
    "version": version,
}
resp = requests.post(url + "/put", json=payload)
print("put:   ", resp.json())

# 用旧 version 更新，应该返回 ErrVersion
payload = {
    "key": "name",
    "value": "carol",
    "version": 1,
}
resp = requests.post(url + "/put", json=payload)
print("stale: ", resp.json())

# 查不存在的 key，应该返回 ErrNoKey
payload = {
    "key": "nobody",
}
resp = requests.post(url + "/get", json=payload)
print("miss:  ", resp.json())
