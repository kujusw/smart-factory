#!/usr/bin/env python3
"""
WebSocket 服务启动脚本
只启动 WebSocket 服务器和 Redis 广播器
"""

import asyncio
import logging
import os
import sys
import signal
from datetime import datetime

# 添加项目根目录到 Python 路径
project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.append(project_root)

# 加载环境变量
from dotenv import load_dotenv
load_dotenv()

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# 全局变量用于优雅关闭
shutdown_event = asyncio.Event()
websocket_server = None
redis_broadcaster = None

def signal_handler(signum, frame):
    """信号处理器"""
    logger.info(f"收到信号 {signum}，开始优雅关闭...")
    shutdown_event.set()

def start_flask_app():
    """启动Flask应用"""
    try:
        from app import create_app
        
        app = create_app()
        
        # 获取配置
        host = os.getenv('FLASK_HOST', '0.0.0.0')
        port = int(os.getenv('FLASK_PORT', 5000))
        debug = os.getenv('FLASK_DEBUG', 'False').lower() == 'true'  # 改为False避免线程问题
        
        logger.info(f"启动Flask服务器: http://{host}:{port}")
        
        # 禁用信号处理和重载器，避免线程问题
        app.run(
            host=host, 
            port=port, 
            debug=True,  
            threaded=True,
            use_reloader=False,  # 禁用重载器
            use_debugger=False   # 禁用调试器
        )
        
    except Exception as e:
        logger.error(f"Flask服务器启动失败: {e}")
        import traceback
        logger.error(f"错误详情: {traceback.format_exc()}")

async def websocket_handler(websocket, path):
    """WebSocket处理器"""
    client_address = websocket.remote_address
    logger.info(f"新连接: {client_address}")
    
    try:
        # 发送欢迎消息
        welcome_message = {
            "type": "welcome",
            "message": "WebSocket连接成功！",
            "timestamp": datetime.now().isoformat(),
            "client_address": f"{client_address[0]}:{client_address[1]}"
        }
        await websocket.send(json.dumps(welcome_message, ensure_ascii=False))
        
        # 监听客户端消息
        async for message in websocket:
            logger.info(f"收到消息: {message}")
            
            try:
                data = json.loads(message)
                message_type = data.get('type', 'unknown')
                
                if message_type == 'ping':
                    # 响应心跳
                    pong_message = {
                        "type": "pong",
                        "timestamp": datetime.now().isoformat()
                    }
                    await websocket.send(json.dumps(pong_message, ensure_ascii=False))
                    logger.info("发送心跳响应")
                
                elif message_type == 'test':
                    # 响应测试消息
                    test_response = {
                        "type": "test_response",
                        "message": "测试消息收到！",
                        "timestamp": datetime.now().isoformat()
                    }
                    await websocket.send(json.dumps(test_response, ensure_ascii=False))
                    logger.info("发送测试响应")
                
                else:
                    # 回显其他消息
                    echo_message = {
                        "type": "echo",
                        "message": "消息已收到",
                        "timestamp": datetime.now().isoformat(),
                        "original": data
                    }
                    await websocket.send(json.dumps(echo_message, ensure_ascii=False))
                    logger.info("发送回显消息")
                    
            except json.JSONDecodeError:
                # 处理非JSON消息
                text_response = {
                    "type": "text_response",
                    "message": f"收到文本消息: {message}",
                    "timestamp": datetime.now().isoformat()
                }
                await websocket.send(json.dumps(text_response, ensure_ascii=False))
                logger.info("发送文本响应")
                
    except websockets.exceptions.ConnectionClosed:
        logger.info(f"连接已关闭: {client_address}")
    except Exception as e:
        logger.error(f"处理连接时出错: {e}")

async def start_websocket_server():
    """启动WebSocket服务器"""
    try:
        # 获取配置
        host = os.getenv('WEBSOCKET_HOST', '0.0.0.0')
        port = int(os.getenv('WEBSOCKET_PORT', 8765))
        
        logger.info(f"启动WebSocket服务器: ws://{host}:{port}")
        
        # 启动WebSocket服务器
        server = await websockets.serve(
            websocket_handler,
            host,
            port,
            ping_interval=30,
            ping_timeout=10,
            close_timeout=10
        )
        
        logger.info("✅ WebSocket服务器启动成功！")
        logger.info("等待连接...")
        
        await server.wait_closed()
        
    except Exception as e:
        logger.error(f"WebSocket服务器启动失败: {e}")
        import traceback
        logger.error(f"错误详情: {traceback.format_exc()}")

def run_flask_in_thread():
    """在线程中运行Flask应用"""
    try:
        start_flask_app()
    except Exception as e:
        logger.error(f"Flask线程运行失败: {e}")

async def main():
    """主函数"""
    logger.info("=" * 50)
    logger.info("启动智能工厂服务")
    logger.info("=" * 50)
    
    try:
        # 在单独线程中启动Flask应用
        flask_thread = threading.Thread(target=run_flask_in_thread, daemon=True)
        flask_thread.start()
        logger.info("Flask应用已在后台线程启动")
        
        # 等待一下让Flask启动
        await asyncio.sleep(2)
        
        # 启动WebSocket服务器
        logger.info("启动WebSocket服务器...")
        websocket_task = asyncio.create_task(start_websocket_server())
        
        # 启动Redis WebSocket广播器
        logger.info("启动Redis WebSocket广播器...")
        from services.redis_websocket_broadcaster import RedisWebSocketBroadcaster
        
        config = {
            'redis_url': os.getenv('REDIS_URL', 'redis://localhost:6379/0')
        }
        broadcaster = RedisWebSocketBroadcaster(config)
        broadcaster_task = asyncio.create_task(broadcaster.start())
        
        # 等待所有任务
        await asyncio.gather(websocket_task, broadcaster_task)
        
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在停止所有服务...")
    except Exception as e:
        logger.error(f"服务运行失败: {e}")
        import traceback
        logger.error(f"错误详情: {traceback.format_exc()}")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("程序被用户中断")
    except Exception as e:
        logger.error(f"程序运行失败: {e}")
