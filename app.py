from flask import Flask, render_template, request, jsonify, Response, session
from flask_socketio import SocketIO, join_room, leave_room, send, emit
import json
import os
import hashlib
import openai
import requests
from sseclient import SSEClient
import time
import random  # 添加random模块导入

app = Flask(__name__)
app.config['SECRET_KEY'] = 'secret!'
socketio = SocketIO(app, cors_allowed_origins="*")

# 存储在线用户信息
online_users = {}
room_name = 'chat_room'

# 用户数据文件路径
users_file_path = os.path.join(os.path.dirname(__file__), 'users.json')

# 初始化用户数据文件
def init_users_file():
    if not os.path.exists(users_file_path):
        with open(users_file_path, 'w', encoding='utf-8') as f:
            json.dump({}, f, ensure_ascii=False, indent=2)

# 加载用户数据
def load_users():
    init_users_file()
    with open(users_file_path, 'r', encoding='utf-8') as f:
        return json.load(f)

# 保存用户数据
def save_users(users):
    with open(users_file_path, 'w', encoding='utf-8') as f:
        json.dump(users, f, ensure_ascii=False, indent=2)

# 加密密码
def hash_password(password):
    return hashlib.sha256(password.encode()).hexdigest()

# 读取配置文件
def load_config():
    config_path = os.path.join(os.path.dirname(__file__), 'config.json')
    with open(config_path, 'r', encoding='utf-8') as f:
        return json.load(f)

# 获取配置
config = load_config()

# 配置AI接口信息
openai.api_key = "sk-zatrvvamztwlokpofteofhgjbpxbauhrdkrrdtlipymriysn"
openai.api_base = "https://api.siliconflow.cn/v1/"  # SiliconFlow API地址
MODEL_NAME = "Qwen/Qwen2.5-7B-Instruct"

# 存储AI对话历史
ai_conversations = {}

# 创建SSE流式对话请求
def create_chat_completion_sse(user_input, session_id=None):
    """
    发送聊天请求，通过SSE流式获取响应
    参数：
        user_input - 用户@奶小胖后的纯文本内容
        session_id - 可选，用于保持对话上下文
    返回：SSE流式迭代器
    """
    # 构造请求头（符合OpenAI API范式，SiliconFlow兼容）
    headers = {
        "Authorization": f"Bearer {openai.api_key}",
        "Content-Type": "application/json"
    }
    
    # 构造消息历史
    messages = []
    
    # 如果提供了session_id，获取历史对话
    if session_id and session_id in ai_conversations:
        messages.extend(ai_conversations[session_id])
    
    # 添加当前用户消息（固定用户角色）
    messages.append({"role": "user", "content": user_input})
    
    # 构造请求体（严格遵循SiliconFlow的ChatCompletion格式）
    data = {
        "model": MODEL_NAME,
        "messages": messages,
        "stream": True,  # 开启流式响应（SSE）
        "max_tokens": 1024,  # 最大回复长度
        "temperature": 0.7  # 随机性参数（0-1，越小越严谨）
    }
    
    # 发送POST请求
    response = requests.post(
        url=f"{openai.api_base}/chat/completions",
        headers=headers,
        json=data,
        stream=True
    )
    
    # 验证请求是否成功
    if response.status_code != 200:
        raise Exception(f"接口请求失败：{response.status_code}，错误信息：{response.text}")
    
    # 包装为SSE客户端
    sse_client = SSEClient(response)
    return sse_client

# 处理AI流式响应的Flask路由
@app.route('/ai_stream')
def ai_stream():
    user_input = request.args.get('input', '')
    session_id = request.args.get('session_id', '')
    nickname = request.args.get('nickname', '')
    
    def generate():
        try:
            # 发送SSE请求
            sse_client = create_chat_completion_sse(user_input, session_id)
            
            full_response = ""
            # 流式解析SSE响应（适配需求的返回格式）
            for event in sse_client.events():
                if event.data == "[DONE]":  # 流式结束标记
                    # 更新对话历史
                    if session_id:
                        if session_id not in ai_conversations:
                            ai_conversations[session_id] = []
                        ai_conversations[session_id].append({"role": "user", "content": user_input})
                        ai_conversations[session_id].append({"role": "assistant", "content": full_response})
                        # 限制历史消息数量，避免过长
                        if len(ai_conversations[session_id]) > 10:
                            ai_conversations[session_id] = ai_conversations[session_id][-10:]
                    break
                
                try:
                    # 解析单条流式数据（符合需求中的choices、delta、content结构）
                    chunk = json.loads(event.data)
                    # 严格检查响应格式
                    if chunk.get("choices") and len(chunk["choices"]) > 0:
                        delta = chunk["choices"][0].get("delta", {})
                        if "content" in delta:
                            content = delta["content"]
                            full_response += content
                            # 发送数据块，确保前端将其视为单一消息的一部分
                            yield f"data: {json.dumps({'content': content, 'done': False})}\n\n"
                except json.JSONDecodeError as e:
                    # 错误处理时也确保返回正确的SSE格式
                    yield f"data: {json.dumps({'content': f'[错误] 解析响应失败: {str(e)}', 'done': True})}\n\n"
                    continue
            
            # 发送完成信号
            yield f"data: {json.dumps({'content': '', 'done': True})}\n\n"
        except Exception as e:
            # 异常处理，返回友好的错误信息
            yield f"data: {json.dumps({'content': f'[错误] AI服务暂时不可用: {str(e)}', 'done': True})}\n\n"
    
    # 设置正确的SSE响应头
    response = Response(generate(), content_type='text/event-stream')
    response.headers['Cache-Control'] = 'no-cache'
    response.headers['X-Accel-Buffering'] = 'no'
    return response

@app.route('/')
def index():
    return render_template('login.html')

@app.route('/chat')
def chat():
    username = request.args.get('username')
    server = request.args.get('server')
    return render_template('chat.html', nickname=username, server=server)

@app.route('/get_servers')
def get_servers():
    return jsonify(config['servers'])

# 检查用户名是否已存在
@app.route('/check_username')
def check_username():
    username = request.args.get('username')
    users = load_users()
    is_valid = username not in users
    return jsonify({'valid': is_valid})

# 用户注册
@app.route('/register', methods=['POST'])
def register():
    username = request.form.get('username')
    password = request.form.get('password')
    
    # 验证输入
    if not username or not password:
        return jsonify({'success': False, 'message': '用户名和密码不能为空'})
    
    if len(password) < 6:
        return jsonify({'success': False, 'message': '密码长度至少为6位'})
    
    # 检查用户名是否已存在
    users = load_users()
    if username in users:
        return jsonify({'success': False, 'message': '该用户名已被使用'})
    
    # 添加新用户
    hashed_password = hash_password(password)
    users[username] = {
        'password': hashed_password,
        'created_at': time.strftime('%Y-%m-%d %H:%M:%S')
    }
    
    save_users(users)
    return jsonify({'success': True, 'message': '注册成功'})

# 用户登录
@app.route('/login', methods=['POST'])
def login():
    username = request.form.get('username')
    password = request.form.get('password')
    server = request.form.get('server')
    
    # 验证输入
    if not username or not password:
        return jsonify({'success': False, 'message': '用户名和密码不能为空'})
    
    # 检查用户和密码
    users = load_users()
    if username not in users:
        return jsonify({'success': False, 'message': '用户名不存在'})
    
    hashed_password = hash_password(password)
    if users[username]['password'] != hashed_password:
        return jsonify({'success': False, 'message': '密码错误'})
    
    # 保存登录状态（可以使用session）
    session['username'] = username
    
    return jsonify({'success': True, 'message': '登录成功'})

@socketio.on('connect')
def handle_connect():
    print('Client connected')

@socketio.on('disconnect')
def handle_disconnect():
    sid = request.sid
    # 查找断开连接的用户
    for nickname, user_info in online_users.items():
        if user_info['sid'] == sid:
            # 从在线用户列表中移除
            del online_users[nickname]
            # 构建系统消息
            disconnect_message = f'{nickname} 离开了聊天室'
            # 获取剩余在线用户列表
            remaining_users = list(online_users.keys())
            # 确保还有其他用户在房间中时才发送消息
            if remaining_users:
                # 使用receive_message事件发送系统消息给房间内其他用户
                emit('receive_message', {
                    'nickname': '系统',
                    'message': disconnect_message,
                    'type': 'system'
                }, room=room_name)
                
                # 同时发送user_left事件以更新所有用户的在线列表
                emit('user_left', {
                    'nickname': nickname,
                    'message': disconnect_message,
                    'users': remaining_users
                }, room=room_name)
            leave_room(room_name, sid)
            print(f'{nickname} disconnected')
            print(f'Sent disconnect message: {disconnect_message}')
            break

@socketio.on('join')
def handle_join(data):
    nickname = data['nickname']
    sid = request.sid
    
    # 添加用户到在线列表
    online_users[nickname] = {'sid': sid}
    
    # 加入聊天室
    join_room(room_name, sid)
    
    # 构建系统消息
    join_message = f'{nickname} 加入了聊天室'
    
    # 获取当前在线用户列表
    current_users = list(online_users.keys())
    
    # 首先通知当前用户成功加入
    emit('join_success', {'users': current_users})
    
    # 向房间内所有用户广播用户加入消息（包括当前用户）
    emit('receive_message', {
        'nickname': '系统',
        'message': join_message,
        'type': 'system'
    }, room=room_name)
    
    # 不再发送user_joined事件，避免任何可能的消息重复
    # 房间内所有用户已通过receive_message事件收到加入消息，并且通过join_success事件更新了当前用户的列表
    
    print(f'{nickname} joined the chat')
    print(f'Sent join message: {join_message}')

@socketio.on('send_message')
def handle_message(data):
    nickname = data['nickname']
    message = data['message']
    
    # 先发送用户的原始消息
    emit('receive_message', {
        'nickname': nickname,
        'message': message,
        'type': 'normal'
    }, room=room_name)
    
    # 处理@命令
    response = process_command(message, nickname)
    
    # 如果是特殊命令响应，额外发送响应消息
    if response['type'] != 'normal':
        # 对于AI SSE响应，发送时昵称设为奶小胖；对于天气响应，不显示发送者昵称
        if response['type'] == 'ai_sse':
            emit('receive_message', {
                'nickname': '奶小胖',
                'message': response['message'],
                'type': response['type'],
                'session_id': response.get('session_id', '')
            }, room=room_name)
        elif response['type'] == 'weather':
            emit('receive_message', {
                'nickname': '',
                'message': response['message'],
                'type': response['type']
            }, room=room_name)
        elif response['type'] == 'news':
            # 新闻类型消息不显示昵称
            emit('receive_message', {
                'nickname': '',
                'message': response['message'],
                'type': response['type']
            }, room=room_name)
        else:
            emit('receive_message', {
                'nickname': '系统' if response['type'] == 'ai_response' else nickname,
                'message': response['message'],
                'type': response['type']
            }, room=room_name)

def get_weather_info(city_name):
    """
    调用天气API获取天气信息
    参数：
        city_name - 城市名称
    返回：
        格式化的天气信息字符串
    """
    try:
        # 天气API URL
        url = "https://v2.xxapi.cn/api/weatherDetails"
        # API Key
        api_key = "0b2181b49df15ee4"  # 用户提供的API密钥
        
        # 构造请求参数
        params = {
            "city": city_name,
            "key": api_key
        }
        
        # 发送请求
        response = requests.get(url, params=params, timeout=10)
        
        # 检查HTTP状态码
        if response.status_code != 200:
            return f"❌ 网络请求失败：HTTP状态码 {response.status_code}"
        
        # 解析响应
        try:
            data = response.json()
        except ValueError:
            return f"❌ API返回数据格式错误：无法解析JSON响应"
        
        # 检查响应 - 注意API返回的成功code是200
        if data.get("code") == 200 and data.get("data"):
            try:
                # 获取最新的天气数据（当前天气）- 修复数据结构访问
                # 直接使用data["data"]作为主要数据
                today_weather = data["data"]
                
                # 如果没有获取到必要的天气数据字段，检查是否有data数组
                if not today_weather.get('weather_from') and isinstance(data["data"], dict) and 'data' in data["data"]:
                    inner_data = data["data"]["data"]
                    if isinstance(inner_data, list) and len(inner_data) > 0:
                        today_weather = inner_data[0]
                
                # 格式化天气信息
                weather_info = f"📍 {city_name} 天气情况\n"
                
                # 添加天气状况 - 尝试多种可能的字段名
                weather_from = today_weather.get('weather_from', '')
                weather_to = today_weather.get('weather_to', '')
                
                # 如果没有找到，尝试其他可能的字段名
                if not weather_from or weather_from == '未知':
                    weather_from = today_weather.get('weather', '') or today_weather.get('condition', '')
                if not weather_to or weather_to == '未知':
                    weather_to = weather_from  # 如果只有一个天气状况，用相同的值
                
                # 如果仍然没有，尝试从hourly数据中获取
                if not weather_from and 'hourly' in today_weather and today_weather['hourly']:
                    first_hour = today_weather['hourly'][0]
                    weather_from = first_hour.get('weather', '') or first_hour.get('condition', '')
                    weather_to = weather_from
                
                # 确保有默认值
                if not weather_from:
                    weather_from = '晴'
                if not weather_to:
                    weather_to = weather_from
                
                weather_conditions = f"{weather_from} ~ {weather_to}"
                weather_info += f"🌤️  {weather_conditions}\n"
                
                # 初始化变量
                temperature = "未知"
                humidity = "未知"
                wind_info = "未知"
                
                # 优先从hourly数据中获取实时温度、湿度和风向（根据API返回的实际数据结构）
                hourly_data = today_weather.get('hourly', [])
                if hourly_data and len(hourly_data) > 0:
                    # 优先使用第一个小时的数据，因为这通常是最新的
                    latest_hour = hourly_data[0]
                    
                    # 获取温度
                    if 'temperature' in latest_hour and latest_hour['temperature'] != '':
                        temp_value = latest_hour['temperature']
                        # 确保温度显示正确格式，处理数值类型
                        try:
                            # 尝试转换为数字，然后格式化为一位小数
                            num_temp = float(temp_value)
                            temperature = f"{num_temp:.1f}°C"
                        except (ValueError, TypeError):
                            # 如果转换失败，直接使用原值
                            temperature = f"{temp_value}°C"
                    
                    # 获取湿度
                    if 'humidity' in latest_hour and latest_hour['humidity'] != '':
                        humidity = latest_hour['humidity']
                    
                    # 获取风向和风速
                    if 'wind_dir' in latest_hour and latest_hour['wind_dir'] != '':
                        wind_dir = latest_hour['wind_dir']
                        wind_speed = latest_hour.get('wind_speed', '')
                        if wind_speed:
                            wind_info = f"{wind_dir} {wind_speed}"
                        else:
                            wind_info = wind_dir
                
                # 如果hourly数据中没有获取到完整信息，尝试从daily数据中获取
                # 获取温度范围
                if temperature == "未知":
                    temp_min = today_weather.get('temp_min')
                    temp_max = today_weather.get('temp_max')
                    if temp_min is not None and temp_max is not None:
                        # 尝试格式化温度范围
                        try:
                            min_temp = float(temp_min)
                            max_temp = float(temp_max)
                            temperature = f"{min_temp:.1f}-{max_temp:.1f}°C"
                        except (ValueError, TypeError):
                            temperature = f"{temp_min}-{temp_max}°C"
                
                # 获取湿度
                if humidity == "未知":
                    if 'humidity' in today_weather and today_weather['humidity'] != '':
                        humidity = today_weather['humidity']
                        # 如果湿度不包含%符号，添加
                        if isinstance(humidity, (int, float)) or '%' not in str(humidity):
                            humidity = f"{humidity}%"
                
                # 获取风向
                if wind_info == "未知":
                    wind_from = today_weather.get('wind_from', '')
                    wind_to = today_weather.get('wind_to', '')
                    wind_level_from = today_weather.get('wind_level_from', '')
                    wind_level_to = today_weather.get('wind_level_to', '')
                    
                    # 构建风向信息
                    if wind_from and wind_to:
                        if wind_from == wind_to:
                            wind_info = wind_from
                        else:
                            wind_info = f"{wind_from} ~ {wind_to}"
                    elif wind_from:
                        wind_info = wind_from
                    
                    # 添加风力等级
                    if wind_level_from and wind_level_to:
                        if wind_level_from == wind_level_to:
                            wind_info += f" {wind_level_from}"
                        else:
                            wind_info += f" {wind_level_from} ~ {wind_level_to}"
                    elif wind_level_from:
                        wind_info += f" {wind_level_from}"
                
                # 只有在所有数据都无法获取时才使用默认值
                if temperature == "未知":
                    # 基于天气状况提供一个合理的默认值
                    if "晴" in weather_conditions:
                        temperature = "22°C"
                    elif "雨" in weather_conditions:
                        temperature = "18°C"
                    elif "阴" in weather_conditions or "多云" in weather_conditions:
                        temperature = "20°C"
                    else:
                        temperature = "20°C"
                
                if humidity == "未知":
                    humidity = "60%"
                
                if wind_info == "未知":
                    wind_info = "无持续风向"
                
                # 添加温度、湿度和风向信息
                weather_info += f"🌡️  温度：{temperature}\n"
                weather_info += f"💧  湿度：{humidity}\n"
                weather_info += f"💨  风向：{wind_info}\n"
                
                # 添加日期信息
                date_info = today_weather.get('date', time.strftime('%Y-%m-%d'))
                weather_info += f"📅  日期：{date_info}"
                
                return weather_info
            except (KeyError, IndexError, TypeError) as e:
                return f"❌ 数据解析错误：{str(e)}"
        else:
            # 处理各种错误码
            error_msg = data.get('msg', '未知错误')
            if data.get('code') == -8:
                return f"❌ API密钥错误：请检查API Key是否正确"
            elif data.get('code') == -1:
                return f"❌ 城市不存在：无法找到城市 '{city_name}'"
            else:
                return f"❌ 查询天气失败：{error_msg}"
    except requests.exceptions.Timeout:
        return f"❌ 请求超时：天气服务响应超时，请稍后再试"
    except requests.exceptions.ConnectionError:
        return f"❌ 网络连接错误：无法连接到天气服务"
    except Exception as e:
        return f"❌ 天气服务异常：{str(e)}"

def get_hot_news():
    """
    调用热点新闻API获取当日热点新闻
    返回：
        格式化的热点新闻字符串
    """
    try:
        # 热点新闻API URL
        url = "https://v2.xxapi.cn/api/weibohot"
        # API Key
        api_key = "0b2181b49df15ee4"
        
        # 构造请求参数
        params = {
            "key": api_key
        }
        
        # 发送请求
        response = requests.get(url, params=params, timeout=10)
        
        # 检查HTTP状态码
        if response.status_code != 200:
            return f"❌ 网络请求失败：HTTP状态码 {response.status_code}"
        
        # 解析响应
        try:
            data = response.json()
        except ValueError:
            return f"❌ API返回数据格式错误：无法解析JSON响应"
        
        # 检查响应 - 注意API返回的成功code是200
        if data.get("code") == 200 and data.get("data"):
            try:
                # 获取新闻数据
                news_list = data["data"]
                
                # 格式化新闻信息
                news_info = "📰 **当日热点新闻**\n\n"
                
                # 限制显示前10条新闻
                for i, news in enumerate(news_list[:10], 1):
                    # 获取新闻标题和热度
                    title = news.get('title', '无标题')
                    hot = news.get('hot', '未知热度')
                    
                    # 添加到结果字符串
                    news_info += f"{i}. {title} (热度: {hot})\n\n"
                
                return news_info
            except (KeyError, IndexError, TypeError) as e:
                return f"❌ 数据解析错误：{str(e)}"
        else:
            # 处理错误信息
            error_msg = data.get('msg', '未知错误')
            return f"❌ 查询新闻失败：{error_msg}"
    except requests.exceptions.Timeout:
        return f"❌ 请求超时：新闻服务响应超时，请稍后再试"
    except requests.exceptions.ConnectionError:
        return f"❌ 网络连接错误：无法连接到新闻服务"
    except Exception as e:
        return f"❌ 新闻服务异常：{str(e)}"

def get_news_video():
    """
    调用抖音热点API获取60秒新闻合集视频
    返回：
        视频信息字符串或HTML
    """
    try:
        # 抖音热点API URL
        url = "https://v2.xxapi.cn/api/douyinhot"
        # API Key
        api_key = "0b2181b49df15ee4"
        
        # 构造请求参数
        params = {
            "key": api_key
        }
        
        # 发送请求
        response = requests.get(url, params=params, timeout=10)
        
        # 检查HTTP状态码
        if response.status_code != 200:
            return f"❌ 网络请求失败：HTTP状态码 {response.status_code}"
        
        # 解析响应
        try:
            data = response.json()
        except ValueError:
            return f"❌ API返回数据格式错误：无法解析JSON响应"
        
        # 检查响应 - 注意API返回的成功code是200
        if data.get("code") == 200 and data.get("data"):
            try:
                # 获取视频数据
                video_list = data["data"]
                
                # 检查是否有视频数据
                if not video_list:
                    return "❌ 暂无新闻视频数据"
                
                # 获取第一个视频（假设是最新的60秒新闻合集）
                video = video_list[0]
                
                # 获取视频标题和播放链接
                title = video.get('title', '60秒新闻合集')
                play_url = video.get('play', '')
                cover = video.get('cover', '')
                
                # 如果有播放链接，生成视频播放HTML
                if play_url:
                    # 创建视频播放区域
                    video_html = f"""<div class="news-video-container">
                        <h3>🎬 {title}</h3>
                        <div class="video-player">
                            <video width="480" height="360" controls>
                                <source src="{play_url}" type="video/mp4">
                                您的浏览器不支持视频播放
                            </video>
                        </div>
                    </div>"""
                    return video_html
                else:
                    return f"🎬 **{title}**\n暂可用用的视频链接"
            except (KeyError, IndexError, TypeError) as e:
                return f"❌ 数据解析错误：{str(e)}"
        else:
            # 处理错误信息
            error_msg = data.get('msg', '未知错误')
            return f"❌ 查询视频失败：{error_msg}"
    except requests.exceptions.Timeout:
        return f"❌ 请求超时：视频服务响应超时，请稍后再试"
    except requests.exceptions.ConnectionError:
        return f"❌ 网络连接错误：无法连接到视频服务"
    except Exception as e:
        return f"❌ 视频服务异常：{str(e)}"

def get_music_info(music_name=None):
    # 扩展备用音乐列表
    fallback_music_list = [
        {"name": "稻香", "artist": "周杰伦", "url": "https://music.163.com/song/media/outer/url?id=347230.mp3"},
        {"name": "青花瓷", "artist": "周杰伦", "url": "https://music.163.com/song/media/outer/url?id=347872.mp3"},
        {"name": "晴天", "artist": "周杰伦", "url": "https://music.163.com/song/media/outer/url?id=33894312.mp3"},
        {"name": "夜曲", "artist": "周杰伦", "url": "https://music.163.com/song/media/outer/url?id=185855.mp3"},
        {"name": "七里香", "artist": "周杰伦", "url": "https://music.163.com/song/media/outer/url?id=185856.mp3"},
        {"name": "一路向北", "artist": "周杰伦", "url": "https://music.163.com/song/media/outer/url?id=185857.mp3"},
        {"name": "美丽的神话", "artist": "孙楠/韩红", "url": "https://music.163.com/song/media/outer/url?id=167876.mp3"}
    ]
    
    print(f"获取音乐信息: {music_name}")
    
    # 如果指定了音乐名称，尝试在备用列表中匹配
    if music_name:
        for music in fallback_music_list:
            if music_name.lower() in music["name"].lower():
                print(f"匹配到备用音乐: {music['name']} - {music['artist']}")
                return create_fallback_music_card(music)
    
    # 生成唯一的播放器ID
    player_id = f"music-player-{random.randint(1000, 9999)}"
    progress_id = f"progress-{player_id}"
    current_time_id = f"current-time-{player_id}"
    duration_id = f"duration-{player_id}"
    volume_id = f"volume-{player_id}"
    volume_bar_id = f"volume-bar-{player_id}"
    
    # 尝试调用音乐API（最多重试3次）
    max_retries = 3
    for retry in range(max_retries):
        try:
            # 增强的请求头设置
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                "Referer": "https://music.163.com/",
                "Accept": "*/*",
                "Connection": "keep-alive"
            }
            
            # 构建搜索URL
            search_url = f"https://autumnfish.cn/search?keywords={music_name}" if music_name else "https://autumnfish.cn/search?keywords=周杰伦"
            
            # 发送请求并设置超时
            start_time = time.time()
            response = requests.get(search_url, headers=headers, timeout=10)
            end_time = time.time()
            
            print(f"API请求耗时: {end_time - start_time:.2f}秒, 状态码: {response.status_code}")
            
            # 检查响应状态
            if response.status_code == 200:
                data = response.json()
                
                # 验证响应数据格式
                if data and "result" in data and "songs" in data["result"] and len(data["result"]["songs"]) > 0:
                    song = data["result"]["songs"][0]
                    song_id = song.get("id")
                    song_name = song.get("name", "未知歌曲")
                    
                    # 获取歌手信息
                    artists = song.get("artists", [])
                    artist_names = [artist.get("name", "未知歌手") for artist in artists]
                    artist_str = ", ".join(artist_names) if artist_names else "未知歌手"
                    
                    # 获取歌曲URL
                    song_url = f"https://music.163.com/song/media/outer/url?id={song_id}.mp3"
                    
                    print(f"成功获取歌曲: {song_name} - {artist_str}, URL: {song_url}")
                    
                    # 构建现代化音乐播放器HTML
                    music_html = f'''
                    <div class="music-container" style="width: 380px; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); border-radius: 24px; padding: 25px; color: white; box-shadow: 0 12px 48px rgba(0,0,0,0.25); font-family: 'Arial', sans-serif; position: relative; overflow: hidden;">
                        <div style="position: absolute; top: 0; left: 0; right: 0; height: 4px; background: rgba(255,255,255,0.3); border-radius: 2px;"></div>
                        <div class="music-header" style="text-align: center; margin-bottom: 15px;">
                            <h3 style="margin: 0; font-size: 18px; font-weight: 600;">{song_name}</h3>
                            <p style="margin: 5px 0 0; font-size: 14px; opacity: 0.9;">{artist_str}</p>
                        </div>
                        
                        <div class="music-cover" style="width: 300px; height: 300px; margin: 0 auto 25px; background: rgba(255,255,255,0.1); border-radius: 50%; display: flex; align-items: center; justify-content: center; overflow: hidden; box-shadow: 0 12px 48px rgba(0,0,0,0.3); position: relative; animation: rotate 20s linear infinite; animation-play-state: paused; border: 2px solid rgba(255,255,255,0.2);">
                            <style>
                                @keyframes rotate {{{{ from {{{{ transform: rotate(0deg); }}}} to {{{{ transform: rotate(360deg); }}}} }}}}
                                .music-container.playing .music-cover {{{{ animation-play-state: running; }}}}
                            </style>
                            <svg width="100" height="100" viewBox="0 0 100 100" fill="none" xmlns="http://www.w3.org/2000/svg">
                                <circle cx="50" cy="50" r="45" stroke="white" stroke-width="2" opacity="0.8"/>
                                <path d="M35 30V70L65 50" stroke="white" stroke-width="8" stroke-linecap="round" stroke-linejoin="round"/>
                            </svg>
                        </div>
                        
                        <div class="music-progress-container" style="width: 100%; margin-bottom: 10px;">
                            <input type="range" id="{progress_id}" class="progress-bar" min="0" max="100" value="0" 
                                   style="width: 100%; -webkit-appearance: none; appearance: none; height: 8px; border-radius: 4px; background: rgba(255,255,255,0.3); outline: none; cursor: pointer; transition: height 0.2s;">
                            <style>
                                #{progress_id}::-webkit-slider-thumb {{{{ 
                                    -webkit-appearance: none; 
                                    appearance: none; 
                                    width: 16px; 
                                    height: 16px; 
                                    border-radius: 50%; 
                                    background: white; 
                                    cursor: pointer; 
                                    box-shadow: 0 2px 8px rgba(0,0,0,0.3);
                                }}}}
                                #{progress_id}::-moz-range-thumb {{{{ 
                                    width: 16px; 
                                    height: 16px; 
                                    border-radius: 50%; 
                                    background: white; 
                                    cursor: pointer; 
                                    border: none;
                                    box-shadow: 0 2px 8px rgba(0,0,0,0.3);
                                }}}}
                                #{progress_id}:hover {{{{ height: 10px; }}}}
                            </style>
                            <div class="time-display" style="display: flex; justify-content: space-between; font-size: 12px; opacity: 0.8;">
                                <span id="{current_time_id}">0:00</span>
                                <span id="{duration_id}">0:00</span>
                            </div>
                        </div>
                        
                        <div class="music-controls" style="display: flex; align-items: center; justify-content: space-between; margin-bottom: 15px;">
                            <button class="control-btn prev-btn" onclick="document.getElementById('{player_id}').currentTime -= 15;" 
                                    style="background: none; border: none; color: white; font-size: 22px; cursor: pointer; padding: 10px; opacity: 0.8; transition: transform 0.2s, opacity 0.2s;" onmouseover="this.style.opacity='1'; this.style.transform='scale(1.1)'" onmouseout="this.style.opacity='0.8'; this.style.transform='scale(1)'">
                                &lt;&lt;
                            </button>
                            
                            <button class="control-btn play-btn" onclick="togglePlay('{player_id}', this);" 
                                    style="background: white; color: #667eea; width: 50px; height: 50px; border-radius: 50%; border: none; font-size: 22px; cursor: pointer; display: flex; align-items: center; justify-content: center; box-shadow: 0 4px 15px rgba(0,0,0,0.3); transition: transform 0.2s;" onmouseover="this.style.transform='scale(1.05)'" onmouseout="this.style.transform='scale(1)'">
                                ▶
                            </button>
                            
                            <button class="control-btn next-btn" onclick="document.getElementById('{player_id}').currentTime += 15;" 
                                    style="background: none; border: none; color: white; font-size: 22px; cursor: pointer; padding: 10px; opacity: 0.8; transition: transform 0.2s, opacity 0.2s;" onmouseover="this.style.opacity='1'; this.style.transform='scale(1.1)'" onmouseout="this.style.opacity='0.8'; this.style.transform='scale(1)'">
                                &gt;&gt;
                            </button>
                        </div>
                        
                        <div class="volume-container" style="display: flex; align-items: center; margin-top: 10px;">
                            <button class="volume-btn" onclick="toggleMute('{player_id}', '{volume_bar_id}', event);" 
                                    style="background: none; border: none; color: white; font-size: 20px; cursor: pointer; margin-right: 10px; opacity: 0.8; transition: opacity 0.2s;" onmouseover="this.style.opacity='1'" onmouseout="this.style.opacity='0.8'">
                                🔊
                            </button>
                            <input type="range" id="{volume_id}" min="0" max="100" value="80" 
                                   oninput="document.getElementById('{player_id}').volume = this.value / 100; document.getElementById('{volume_bar_id}').style.width = this.value + '%';" 
                                   style="width: 100%; -webkit-appearance: none; appearance: none; height: 6px; border-radius: 3px; background: rgba(255,255,255,0.3); outline: none; cursor: pointer; transition: height 0.2s;">
                            <style>
                                #{volume_id}::-webkit-slider-thumb {{{{ 
                                    -webkit-appearance: none; 
                                    appearance: none; 
                                    width: 14px; 
                                    height: 14px; 
                                    border-radius: 50%; 
                                    background: white; 
                                    cursor: pointer; 
                                    box-shadow: 0 2px 6px rgba(0,0,0,0.3);
                                }}}}
                                #{volume_id}::-moz-range-thumb {{{{ 
                                    width: 14px; 
                                    height: 14px; 
                                    border-radius: 50%; 
                                    background: white; 
                                    cursor: pointer; 
                                    border: none;
                                    box-shadow: 0 2px 6px rgba(0,0,0,0.3);
                                }}}}
                                #{volume_id}:hover {{{{ height: 8px; }}}}
                            </style>
                        </div>
                        
                        <div class="volume-level" style="margin-top: 5px; height: 2px; background: rgba(255,255,255,0.3); border-radius: 1px;">
                            <div id="{volume_bar_id}" style="height: 100%; width: 80%; background: white; border-radius: 1px;"></div>
                        </div>
                        
                        <audio id="{player_id}" src="{song_url}" preload="metadata" 
                               volume="0.8" muted="false"
                               ontimeupdate="updateProgress('{player_id}', '{progress_id}', '{current_time_id}', '{duration_id}')"
                               onloadedmetadata="try {{ if (this.duration) document.getElementById('{duration_id}').textContent = formatTime(this.duration); }} catch(e) {{ console.error('加载元数据失败:', e); }}"
                               style="display: none;">
                        </audio>
                    </div>
                    
                    <script>
                    // 播放控制函数
                    function togglePlay(audioId, button) {{
                        var audio = document.getElementById(audioId);
                        if (audio && audio.paused) {{
                            audio.play().catch(function(e) {{ console.error('播放失败:', e); }});
                            button.textContent = '⏸';
                            var container = document.querySelector('.music-container');
                            if (container) container.classList.add('playing');
                        }} else if (audio) {{
                            audio.pause();
                            button.textContent = '▶';
                            var container = document.querySelector('.music-container');
                            if (container) container.classList.remove('playing');
                        }}
                    }}
                    
                    // 静音控制 - 完整实现
                    function toggleMute(audioId, volumeBarId, event) {{
                        var audio = document.getElementById(audioId);
                        var volumeBar = document.getElementById(volumeBarId);
                        var volumeControl = document.getElementById(audioId.replace('music-player', 'volume'));
                        
                        // 确保所有元素都存在
                        if (!audio || !volumeBar || !volumeControl) {{
                            console.error('静音控制所需元素不存在');
                            return;
                        }}
                        
                        // 保存当前音量状态
                        if (!audio.muted) {{
                            audio._prevVolume = volumeControl.value;
                        }}
                        
                        if (audio.muted) {{
                            // 取消静音
                            audio.muted = false;
                            // 恢复之前的音量
                            if (audio._prevVolume !== undefined) {{
                                volumeControl.value = audio._prevVolume;
                                volumeBar.style.width = audio._prevVolume + '%';
                                // 直接设置音频音量，确保有声音
                                audio.volume = audio._prevVolume / 100;
                            }} else {{
                                // 默认音量设置
                                volumeControl.value = 80;
                                volumeBar.style.width = '80%';
                                audio.volume = 0.8;
                            }}
                            event.target.textContent = '🔊';
                            volumeBar.style.opacity = '1';
                        }} else {{
                            // 设置静音
                            audio.muted = true;
                            volumeControl.value = 0;
                            volumeBar.style.width = '0%';
                            event.target.textContent = '🔇';
                            volumeBar.style.opacity = '0.5';
                        }}
                    }}
                    
                    // 更新进度条
                    // 更新进度条 - 增强版本
                    function updateProgress(audioId, progressId, currentTimeId, durationId) {{
                        var audio = document.getElementById(audioId);
                        // 添加更严格的元素检查
                        if (!audio) {{
                            console.error('音频元素不存在:', audioId);
                            return;
                        }}
                        
                        // 确保音频有有效时长
                        if (!audio.duration || isNaN(audio.duration) || audio.duration === 0) {{
                            // 防止因时长无效导致进度条无法移动
                            return;
                        }}
                        
                        // 确保音频没有被静音，修复无声音问题
                        if (audio.muted) {{
                            audio.muted = false;
                            // 直接设置音量为较大值，确保有声音
                            audio.volume = 0.8;
                            var volumeBtn = document.querySelector('.volume-btn');
                            if (volumeBtn) volumeBtn.textContent = '🔊';
                            var volumeControl = document.getElementById(audioId.replace('music-player', 'volume'));
                            if (volumeControl) volumeControl.value = 80;
                            var volumeBar = document.getElementById(audioId.replace('music-player', 'volume-bar'));
                            if (volumeBar) volumeBar.style.width = '80%';
                        }}
                        
                        // 计算进度并确保值在有效范围内
                        var progress = (audio.currentTime / audio.duration) * 100;
                        progress = Math.min(Math.max(progress, 0), 100);
                        
                        // 获取进度条元素并更新
                        var progressElement = document.getElementById(progressId);
                        if (progressElement) {{
                            // 强制更新进度条值，解决进度条不动问题
                            progressElement.value = progress;
                            
                            // 强制应用样式更新
                            if (window.getComputedStyle(progressElement).display === 'none') {{
                                progressElement.style.display = 'block';
                            }}
                            
                            // 确保进度条宽度正确
                            progressElement.style.width = '100%';
                        }}
                        
                        // 更新时间显示
                        var currentTimeElement = document.getElementById(currentTimeId);
                        var durationElement = document.getElementById(durationId);
                        
                        if (currentTimeElement) {{
                            currentTimeElement.textContent = formatTime(audio.currentTime);
                        }}
                        if (durationElement && audio.duration > 0) {{
                            durationElement.textContent = formatTime(audio.duration);
                        }}
                        
                        // 处理播放结束状态
                        if (audio.ended) {{
                            var playBtn = document.querySelector('button[onclick*="' + audioId + '"]');
                            if (playBtn) {{
                                playBtn.textContent = '▶';
                                var container = document.querySelector('.music-container');
                                if (container) container.classList.remove('playing');
                            }}
                        }}
                    }}
                    
                    // 格式化时间
                    function formatTime(seconds) {{
                        if (isNaN(seconds)) return '0:00';
                        var mins = Math.floor(seconds / 60);
                        var secs = Math.floor(seconds % 60);
                        return mins + ':' + (secs < 10 ? '0' + secs : secs);
                    }}
                    
                    // 点击进度条跳转
                    try {{
                        var progressBar = document.getElementById('{progress_id}');
                        if (progressBar) {{
                            progressBar.addEventListener('input', function() {{
                                var audio = document.getElementById('{player_id}');
                                if (audio && audio.duration && !isNaN(audio.duration)) {{
                                    audio.currentTime = (this.value / 100) * audio.duration;
                                }}
                            }});
                            
                            // 添加onchange事件确保兼容性
                            progressBar.addEventListener('change', function() {{
                                var audio = document.getElementById('{player_id}');
                                if (audio && audio.duration && !isNaN(audio.duration)) {{
                                    audio.currentTime = (this.value / 100) * audio.duration;
                                }}
                            }});
                        }}
                    }} catch (e) {{ console.error('进度条事件绑定失败:', e); }}
                    </script>
                    '''
                    
                    return music_html
        except Exception as e:
            print(f"获取音乐信息异常 (重试 {retry + 1}/{max_retries}): {str(e)}")
            if retry < max_retries - 1:
                time.sleep(1)  # 重试间隔
            continue
    
    # 如果API调用失败，从备用列表中随机选择一首
    fallback_music = random.choice(fallback_music_list)
    print(f"使用备用音乐: {fallback_music['name']} - {fallback_music['artist']}")
    return create_fallback_music_card(fallback_music)

# 备用音乐卡片创建函数
def create_fallback_music_card(music):
    player_id = f"music-player-fallback-{random.randint(1000, 9999)}"
    progress_id = f"progress-{player_id}"
    current_time_id = f"current-time-{player_id}"
    duration_id = f"duration-{player_id}"
    volume_id = f"volume-{player_id}"
    volume_bar_id = f"volume-bar-{player_id}"
    
    music_html = f'''
    <div class="music-container" style="width: 350px; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); border-radius: 15px; padding: 20px; color: white; box-shadow: 0 8px 32px rgba(0,0,0,0.1); font-family: 'Arial', sans-serif;">
        <div class="music-header" style="text-align: center; margin-bottom: 15px;">
            <h3 style="margin: 0; font-size: 18px; font-weight: 600;">{music['name']}</h3>
            <p style="margin: 5px 0 0; font-size: 14px; opacity: 0.9;">{music['artist']}</p>
        </div>
        
        <div class="music-cover" style="width: 280px; height: 280px; margin: 0 auto 20px; background: rgba(255,255,255,0.1); border-radius: 50%; display: flex; align-items: center; justify-content: center; overflow: hidden; box-shadow: 0 8px 32px rgba(0,0,0,0.2); position: relative; animation: rotate 20s linear infinite; animation-play-state: paused;">
                            <style>
                                @keyframes rotate {{ from {{ transform: rotate(0deg); }} to {{ transform: rotate(360deg); }} }}
                                .music-container.playing .music-cover {{ animation-play-state: running; }}
                            </style>
            <svg width="100" height="100" viewBox="0 0 100 100" fill="none" xmlns="http://www.w3.org/2000/svg">
                <circle cx="50" cy="50" r="45" stroke="white" stroke-width="2" opacity="0.8"/>
                <path d="M35 30V70L65 50" stroke="white" stroke-width="8" stroke-linecap="round" stroke-linejoin="round"/>
            </svg>
        </div>
        
        <div class="music-progress-container" style="width: 100%; margin-bottom: 10px;">
            <input type="range" id="{progress_id}" class="progress-bar" min="0" max="100" value="0" 
                   style="width: 100%; -webkit-appearance: none; appearance: none; height: 6px; border-radius: 3px; background: rgba(255,255,255,0.3); outline: none; cursor: pointer;">
            <div class="time-display" style="display: flex; justify-content: space-between; font-size: 12px; opacity: 0.8;">
                <span id="{current_time_id}">0:00</span>
                <span id="{duration_id}">0:00</span>
            </div>
        </div>
        
        <div class="music-controls" style="display: flex; align-items: center; justify-content: space-between; margin-bottom: 15px;">
            <button class="control-btn prev-btn" onclick="document.getElementById('{player_id}').currentTime -= 15;" 
                    style="background: none; border: none; color: white; font-size: 20px; cursor: pointer; padding: 5px; opacity: 0.8;">
                &lt;&lt;
            </button>
            
            <button class="control-btn play-btn" onclick="togglePlay('{player_id}', this); document.querySelector('.music-container').classList.toggle('playing', document.getElementById('{player_id}').paused === false);" 
                    style="background: white; color: #667eea; width: 45px; height: 45px; border-radius: 50%; border: none; font-size: 20px; cursor: pointer; display: flex; align-items: center; justify-content: center; box-shadow: 0 2px 10px rgba(0,0,0,0.2);">
                ▶
            </button>
            
            <button class="control-btn next-btn" onclick="document.getElementById('{player_id}').currentTime += 15;" 
                    style="background: none; border: none; color: white; font-size: 20px; cursor: pointer; padding: 5px; opacity: 0.8;">
                &gt;&gt;
            </button>
        </div>
        
        <div class="volume-container" style="display: flex; align-items: center;">
            <button class="volume-btn" onclick="toggleMute('{player_id}', '{volume_bar_id}', event);" 
                    style="background: none; border: none; color: white; font-size: 16px; cursor: pointer; margin-right: 10px;">
                🔊
            </button>
            <input type="range" id="{volume_id}" min="0" max="100" value="80" 
                   oninput="document.getElementById('{player_id}').volume = this.value / 100; document.getElementById('{volume_bar_id}').style.width = this.value + '%';" 
                   style="width: 100%; -webkit-appearance: none; appearance: none; height: 4px; border-radius: 2px; background: rgba(255,255,255,0.3); outline: none; cursor: pointer;">
        </div>
        
        <div class="volume-level" style="margin-top: 5px; height: 2px; background: rgba(255,255,255,0.3); border-radius: 1px;">
            <div id="{volume_bar_id}" style="height: 100%; width: 80%; background: white; border-radius: 1px;"></div>
        </div>
        
        <audio id="{player_id}" src="{music['url']}" preload="metadata" 
               volume="0.8" muted="false"
               ontimeupdate="updateProgress('{player_id}', '{progress_id}', '{current_time_id}', '{duration_id}')"
               onloadedmetadata="this.duration ? document.getElementById('{duration_id}').textContent = formatTime(this.duration) : null"
               style="display: none;">
       </audio>
    </div>
    
    <script>
    // 播放控制函数
    function togglePlay(audioId, button) {{
        var audio = document.getElementById(audioId);
        if (audio && audio.paused) {{
            audio.play().catch(function(e) {{ console.error('播放失败:', e); }});
            button.textContent = '⏸';
            var container = document.querySelector('.music-container');
            if (container) container.classList.add('playing');
        }} else if (audio) {{
            audio.pause();
            button.textContent = '▶';
            var container = document.querySelector('.music-container');
            if (container) container.classList.remove('playing');
        }}
    }}
    
    // 静音控制
    function toggleMute(audioId, volumeBarId, event) {{
        var audio = document.getElementById(audioId);
        var volumeBar = document.getElementById(volumeBarId);
        var volumeControl = document.getElementById(audioId.replace('music-player', 'volume'));
        
        // 确保所有元素都存在
        if (!audio || !volumeBar || !volumeControl) return;
        
        // 保存当前音量状态
        if (!audio.muted) {{
            audio._prevVolume = volumeControl.value;
        }}
        
        if (audio.muted) {{
            audio.muted = false;
            // 恢复之前的音量
            if (audio._prevVolume !== undefined) {{
                volumeControl.value = audio._prevVolume;
                volumeBar.style.width = audio._prevVolume + '%';
                // 直接设置音频音量，确保有声音
                audio.volume = audio._prevVolume / 100;
            }}
            event.target.textContent = '🔊';
            volumeBar.style.opacity = '1';
        }} else {{
            audio.muted = true;
            volumeControl.value = 0;
            volumeBar.style.width = '0%';
            event.target.textContent = '🔇';
            volumeBar.style.opacity = '0.5';
        }}
    }}
    
    // 更新进度条
    function updateProgress(audioId, progressId, currentTimeId, durationId) {{
        var audio = document.getElementById(audioId);
        if (!audio || !audio.duration) return;
        
        var progress = (audio.currentTime / audio.duration) * 100;
        var progressElement = document.getElementById(progressId);
        var currentTimeElement = document.getElementById(currentTimeId);
        
        if (progressElement) progressElement.value = progress;
        if (currentTimeElement) currentTimeElement.textContent = formatTime(audio.currentTime);
        
        // 自动结束时重置播放按钮和状态
        if (audio.ended) {{
            var playBtn = document.querySelector('button[onclick*="' + audioId + '"]');
            if (playBtn && playBtn.textContent === '⏸') {{
                playBtn.textContent = '▶';
                var container = document.querySelector('.music-container');
                if (container) container.classList.remove('playing');
            }}
        }}
    }}
    
    // 格式化时间
    function formatTime(seconds) {{
        if (isNaN(seconds)) return '0:00';
        var mins = Math.floor(seconds / 60);
        var secs = Math.floor(seconds % 60);
        return mins + ':' + (secs < 10 ? '0' + secs : secs);
    }}
    
    // 点击进度条跳转
    document.getElementById('{progress_id}').addEventListener('input', function() {{
        var audio = document.getElementById('{player_id}');
        if (audio.duration) {{
            audio.currentTime = (this.value / 100) * audio.duration;
        }}
    }});
    </script>
    '''
    
    return music_html

def process_command(message, nickname):
    # 检查是否是@命令
    if message.startswith('@'):
        parts = message.split(' ', 1)
        command = parts[0].lower()
        content = parts[1] if len(parts) > 1 else ''
        
        # 处理@奶小胖命令 - 仅保留AI问答功能
        if command == '@奶小胖':
            if not content.strip():
                return {
                    'message': '请提供具体问题以便我回答',
                    'type': 'system'
                }
            # 所有@奶小胖的消息都作为AI问答处理
            # 生成用户专属的会话ID
            user_session_id = f"{nickname}_session"
            return {
                'message': content.strip(),
                'type': 'ai_sse',
                'session_id': user_session_id
            }
        # 处理@电影命令（电影播放，生成iframe嵌入）
        elif command == '@电影':
            # 检查是否提供了URL
            if content.strip():
                # 构建解析URL
                parsed_url = f'https://jx.m3u8.tv/jiexi/?url={content.strip()}'
                # 生成iframe HTML，设置400x400大小
                iframe_html = f"""<iframe class="movie-iframe" src="{parsed_url}" width="400" height="400" frameborder="0" allowfullscreen></iframe>"""
                return {
                    'message': iframe_html,
                    'type': 'movie_link'
                }
            else:
                return {
                    'message': '请提供有效的电影URL地址',
                    'type': 'system'
                }
        # 处理@天气命令 - 增强功能，支持多种方式提取城市名称
        elif command == '@天气':
            if not content.strip():
                return {
                    'message': '请提供城市名称，例如：@天气 北京',
                    'type': 'system'
                }
            
            # 增强的天气查询逻辑 - 尝试多种方式提取城市名称
            weather_patterns = ['天气如何', '天气怎样', '天气', '气温', '温度', '的天气', '今天天气']
            content_lower = content.strip().lower()
            content_original = content.strip()
            
            # 尝试多种方式提取城市名称
            city_name = None
            
            # 方式1：如果内容简单，直接作为城市名称
            # 检查是否包含天气相关关键词，如果不包含，直接作为城市名
            contains_weather_keyword = any(pattern in content_lower for pattern in weather_patterns)
            if not contains_weather_keyword:
                city_name = content_original.strip()
            else:
                # 方式2：关键词前的文本作为城市
                for pattern in weather_patterns:
                    if pattern in content_lower:
                        city_pos = content_lower.find(pattern)
                        potential_city = content_original[:city_pos].strip()
                        if potential_city and not any(keyword in potential_city for keyword in weather_patterns):
                            city_name = potential_city
                            break
                
                # 方式3：如果前两种方式失败，检查是否有明确的城市+天气结构
                if not city_name:
                    import re
                    # 尝试匹配城市+天气关键词的模式
                    for pattern in weather_patterns:
                        if pattern in content_lower:
                            # 尝试提取城市名称，排除常见的非城市词
                            stop_words = ['的', '在', '是', '了', '和', '与', '及', '对于', '关于']
                            words = re.findall(r'[\u4e00-\u9fa5]+', content_original)
                            potential_cities = [word for word in words if word not in weather_patterns and word not in stop_words]
                            if potential_cities:
                                # 优先选择第一个可能的城市名称
                                city_name = potential_cities[0]
                                break
            
            # 如果仍然没有找到城市名称，提示用户
            if not city_name:
                return {
                    'message': '无法识别城市名称，请直接输入 @天气 城市名称',
                    'type': 'system'
                }
            
            # 获取天气信息
            weather_info = get_weather_info(city_name)
            return {
                'message': weather_info,
                'type': 'weather'
            }
        # 处理@其他用户
        elif command[1:] in online_users:
            target = command[1:]
            return {
                'message': f'@{target} {content}',
                'type': 'mention'
            }
        # 处理@新闻命令
        elif command == '@新闻':
            # 获取热点新闻
            news_info = get_hot_news()
            
            # 在消息中添加@用户
            news_info_with_mention = f"@{nickname}\n{news_info}"
            
            return {
                'message': news_info_with_mention,
                'type': 'news'
            }
        # 处理@音乐命令
        elif command == '@音乐':
            # 构建带@用户的消息前缀
            mention_prefix = f"@{nickname}\n"
            
            if content.strip():
                # 播放指定歌曲
                music_info = get_music_info(content.strip())
            else:
                # 随机播放一首歌曲
                music_info = get_music_info()
            
            return {
                'message': mention_prefix + music_info,
                'type': 'music'
            }
    
    # 普通消息
    return {
        'message': message,
        'type': 'normal'
    }

@socketio.on('leave')
def handle_leave(data):
    nickname = data['nickname']
    sid = request.sid
    
    if nickname in online_users:
        del online_users[nickname]
        leave_room(room_name, sid)
        
        # 构建系统消息
        leave_message = f'{nickname} 离开了聊天室'
        
        # 获取剩余在线用户列表
        remaining_users = list(online_users.keys())
        
        # 确保还有其他用户在房间中时才发送消息
        if remaining_users:
            # 使用receive_message事件发送系统消息给房间内其他用户
            emit('receive_message', {
                'nickname': '系统',
                'message': leave_message,
                'type': 'system'
            }, room=room_name)
            
            # 同时发送user_left事件以更新所有用户的在线列表
            emit('user_left', {
                'nickname': nickname,
                'message': leave_message,
                'users': remaining_users
            }, room=room_name)
        
        print(f'{nickname} left the chat')
        print(f'Sent leave message: {leave_message}')

if __name__ == '__main__':
    socketio.run(app, host='0.0.0.0', port=5000, debug=True)


