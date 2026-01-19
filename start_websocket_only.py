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
import websockets
import json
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

async def wait_for_dependencies():
    """等待依赖服务启动"""
    logger.info("等待依赖服务启动...")
    
    # 等待Redis连接
    max_retries = 30
    retry_count = 0
    
    while retry_count < max_retries and not shutdown_event.is_set():
        try:
            import redis
            
            redis_client = redis.from_url(
                os.getenv('REDIS_URL', 'redis://localhost:6379/0'),
                decode_responses=True
            )
            redis_client.ping()
            redis_client.close()
            
            logger.info("Redis连接成功")
            break
            
        except Exception as e:
            retry_count += 1
            logger.warning(f"Redis连接失败 (尝试 {retry_count}/{max_retries}): {e}")
            await asyncio.sleep(2)
    
    if retry_count >= max_retries:
        logger.error("Redis连接超时")
        raise Exception("Redis连接失败")

async def start_websocket_server():
    """启动WebSocket服务器"""
    global websocket_server
    
    try:
        host = os.getenv('WEBSOCKET_HOST', '0.0.0.0')
        port = int(os.getenv('WEBSOCKET_PORT', 8765))
        
        logger.info(f"启动WebSocket服务器: ws://{host}:{port}")
        
        # 创建WebSocket服务器
        websocket_server = await websockets.serve(
            websocket_handler,
            host,
            port,
            ping_interval=30,
            ping_timeout=10,
            close_timeout=10
        )
        
        logger.info("WebSocket服务器启动成功")
        logger.info(f"监听地址: ws://{host}:{port}")
        
        # 等待服务器开始监听
        await asyncio.sleep(2)
        
        # 验证端口是否监听
        import socket
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        result = sock.connect_ex((host, port))
        sock.close()
        
        if result == 0:
            logger.info(f"✅ 端口 {port} 正在监听")
        else:
            logger.error(f"❌ 端口 {port} 未监听")
        
        # 等待关闭信号
        try:
            await websocket_server.wait_closed()
        except asyncio.CancelledError:
            logger.info("WebSocket服务器任务被取消")
            
    except Exception as e:
        logger.error(f"WebSocket服务器启动失败: {e}")
        import traceback
        logger.error(f"错误详情: {traceback.format_exc()}")
        raise
    finally:
        if websocket_server:
            websocket_server.close()
            await websocket_server.wait_closed()
            logger.info("WebSocket服务器已关闭")

async def start_redis_broadcaster():
    """启动Redis WebSocket广播器"""
    global redis_broadcaster
    
    try:
        from services.redis_websocket_broadcaster import RedisWebSocketBroadcaster
        
        config = {
            'redis_url': os.getenv('REDIS_URL', 'redis://localhost:6379/0')
        }
        
        redis_broadcaster = RedisWebSocketBroadcaster(config)
        logger.info("启动Redis WebSocket广播器...")
        
        # 启动广播器
        await redis_broadcaster.start()
        
    except Exception as e:
        logger.error(f"Redis广播器启动失败: {e}")
        raise

async def main():
    """主函数"""
    # 注册信号处理器
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)
    
    logger.info("=" * 50)
    logger.info("启动 WebSocket 服务")
    logger.info("=" * 50)
    
    try:
        # 等待依赖服务
        await wait_for_dependencies()
        
        # 启动WebSocket服务器
        logger.info("启动WebSocket服务...")
        
        # 先启动WebSocket服务器
        websocket_task = asyncio.create_task(start_websocket_server())
        
        # 等待WebSocket服务器启动
        await asyncio.sleep(3)
        
        # 然后启动Redis广播器
        try:
            broadcaster_task = asyncio.create_task(start_redis_broadcaster())
            logger.info("Redis广播器启动成功")
        except Exception as e:
            logger.warning(f"Redis广播器启动失败，但WebSocket服务器继续运行: {e}")
            broadcaster_task = None
        
        # 等待所有任务完成或收到关闭信号
        try:
            if broadcaster_task:
                await asyncio.gather(websocket_task, broadcaster_task)
            else:
                await websocket_task
        except asyncio.CancelledError:
            logger.info("任务被取消")
        
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在停止所有服务...")
    except Exception as e:
        logger.error(f"服务运行失败: {e}")
        import traceback
        logger.error(f"错误详情: {traceback.format_exc()}")
        sys.exit(1)
    finally:
        shutdown_event.set()
        logger.info("服务已停止")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("程序被用户中断")
    except Exception as e:
        logger.error(f"程序运行失败: {e}")
        sys.exit(1)
