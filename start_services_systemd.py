#!/usr/bin/env python3
"""
专为systemd设计的启动脚本
优化了启动时间和稳定性
"""

import asyncio
import threading
import logging
import os
import sys
import signal
import time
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
shutdown_event = threading.Event()
flask_app = None
websocket_server = None
redis_broadcaster = None

def signal_handler(signum, frame):
    """信号处理器"""
    logger.info(f"收到信号 {signum}，开始优雅关闭...")
    shutdown_event.set()

def start_flask_app():
    """启动Flask应用"""
    global flask_app
    
    try:
        from app import create_app
        
        flask_app = create_app()
        
        # 获取配置
        host = os.getenv('FLASK_HOST', '0.0.0.0')
        port = int(os.getenv('FLASK_PORT', 5000))
        
        logger.info(f"启动Flask服务器: http://{host}:{port}")
        
        # 为systemd优化配置
        flask_app.run(
            host=host, 
            port=port, 
            debug=False,  # 生产环境关闭debug
            use_reloader=False,  # 关闭重载器
            use_debugger=False,  # 关闭调试器
            threaded=True,
            processes=1
        )
        
    except Exception as e:
        logger.error(f"Flask服务器启动失败: {e}")
        raise

def run_flask_in_thread():
    """在单独线程中运行Flask"""
    try:
        start_flask_app()
    except Exception as e:
        logger.error(f"Flask线程运行失败: {e}")
        shutdown_event.set()

async def start_websocket_server():
    """启动WebSocket服务器"""
    global websocket_server
    
    try:
        import websockets
        from app.websocket_manager import websocket_handler
        
        host = os.getenv('WEBSOCKET_HOST', '0.0.0.0')
        port = int(os.getenv('WEBSOCKET_PORT', 8765))
        
        logger.info(f"启动WebSocket服务器: ws://{host}:{port}")
        
        websocket_server = await websockets.serve(
            websocket_handler,
            host,
            port,
            ping_interval=30,
            ping_timeout=10,
            close_timeout=10
        )
        
        logger.info("WebSocket服务器启动成功")
        
        # 等待服务器开始监听
        await asyncio.sleep(1)
        
        # 等待关闭信号
        try:
            await websocket_server.wait_closed()
        except asyncio.CancelledError:
            logger.info("WebSocket服务器任务被取消")
            
    except Exception as e:
        logger.error(f"WebSocket服务器启动失败: {e}")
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

async def wait_for_dependencies():
    """等待依赖服务启动"""
    logger.info("等待依赖服务启动...")
    
    # 等待数据库连接
    max_retries = 30
    retry_count = 0
    
    while retry_count < max_retries and not shutdown_event.is_set():
        try:
            import psycopg2
            from dotenv import load_dotenv
            
            # 加载环境变量
            load_dotenv()
            
            # 测试数据库连接
            conn = psycopg2.connect(
                host=os.getenv('DB_HOST', 'localhost'),
                port=os.getenv('DB_PORT', '5432'),
                database=os.getenv('DB_NAME', 'smart_factory'),
                user=os.getenv('DB_USER', 'postgres'),
                password=os.getenv('DB_PASSWORD', 'password')
            )
            conn.close()
            
            logger.info("数据库连接成功")
            break
            
        except Exception as e:
            retry_count += 1
            logger.warning(f"数据库连接失败 (尝试 {retry_count}/{max_retries}): {e}")
            await asyncio.sleep(2)
    
    if retry_count >= max_retries:
        logger.error("数据库连接超时")
        raise Exception("数据库连接失败")
    
    # 等待Redis连接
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

async def main():
    """主函数"""
    # 注册信号处理器
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)
    
    logger.info("=" * 50)
    logger.info("启动智能工厂服务 (systemd版本)")
    logger.info("=" * 50)
    
    try:
        # 等待依赖服务
        await wait_for_dependencies()
        
        # 在单独线程中启动Flask应用
        flask_thread = threading.Thread(target=run_flask_in_thread, daemon=True)
        flask_thread.start()
        logger.info("Flask应用已在后台线程启动")
        
        # 等待Flask启动
        await asyncio.sleep(3)
        
        # 启动WebSocket服务器和Redis广播器
        logger.info("启动WebSocket服务...")
        
        websocket_task = asyncio.create_task(start_websocket_server())
        broadcaster_task = asyncio.create_task(start_redis_broadcaster())
        
        # 等待所有任务完成或收到关闭信号
        try:
            await asyncio.gather(websocket_task, broadcaster_task)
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
