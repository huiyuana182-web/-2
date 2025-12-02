import requests
import json

# 测试天气API
url = "https://v2.xxapi.cn/api/weatherDetails"
api_key = "0b2181b49df15ee4"
city = "雅安"

print(f"测试API: {url}")
print(f"城市: {city}")
print(f"API Key: {api_key}")

try:
    response = requests.get(url, params={"city": city, "key": api_key}, timeout=10)
    print(f"\nHTTP状态码: {response.status_code}")
    print(f"响应内容: {response.text}")
    
    # 尝试解析JSON
    try:
        data = response.json()
        print(f"\n解析后的JSON数据:")
        print(json.dumps(data, ensure_ascii=False, indent=2))
        print(f"\ncode字段: {data.get('code')}")
        print(f"msg字段: {data.get('msg')}")
        print(f"data字段类型: {type(data.get('data'))}")
        
        # 详细检查data字段结构
        if isinstance(data.get('data'), dict):
            print(f"\ndata字段的键: {list(data['data'].keys())}")
            # 检查是否有weather键
            if 'weather' in data['data']:
                print(f"weather字段类型: {type(data['data']['weather'])}")
                print(f"weather字段长度: {len(data['data']['weather']) if isinstance(data['data']['weather'], list) else '不是列表'}")
            else:
                print("data字段中没有weather键")
        
    except ValueError as e:
        print(f"\nJSON解析错误: {e}")
except Exception as e:
    print(f"\n请求异常: {e}")