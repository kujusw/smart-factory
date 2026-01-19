#!/usr/bin/env python3
"""
基于Redis的WebSocket广播服务
监听Redis频道并实时推送到WebSocket客户端
"""

import json
import logging
import os
import sys
import asyncio
import redis
from datetime import datetime
from typing import Dict, Any, Optional

# 添加项目根目录到 Python 路径
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(project_root)

# 加载环境变量
from dotenv import load_dotenv
env_path = os.path.join(project_root, '.env')
load_dotenv(env_path)

# 导入WebSocket管理器
from app.websocket_manager import websocket_manager

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class RedisWebSocketBroadcaster:
    """基于Redis的WebSocket广播服务"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.redis_client = None
        self.running = False
        
    def initialize_redis_client(self):
        """初始化Redis客户端"""
        try:
            redis_url = self.config.get('redis_url', 'redis://localhost:6379/0')
            self.redis_client = redis.from_url(redis_url, decode_responses=True)
            
            # 测试连接
            self.redis_client.ping()
            logger.info("Redis客户端初始化成功")
            
        except Exception as e:
            logger.error(f"Redis客户端初始化失败: {e}")
            raise
    
    async def start(self):
        """启动广播服务"""
        logger.info("启动Redis WebSocket广播服务...")
        
        self.initialize_redis_client()
        self.running = True
        
        try:
            # 订阅Redis频道
            pubsub = self.redis_client.pubsub()
            pubsub.subscribe('websocket_broadcast')
            
            logger.info("开始监听Redis频道: websocket_broadcast")
            
            while self.running:
                try:
                    # 获取消息，设置超时
                    message = pubsub.get_message(timeout=1.0)
                    
                    if message and message['type'] == 'message':
                        await self.handle_redis_message(message['data'])
                        
                except Exception as e:
                    logger.error(f"处理Redis消息时出错: {e}")
                    await asyncio.sleep(1)
                    
        except Exception as e:
            logger.error(f"Redis广播服务启动失败: {e}")
            raise
        finally:
            if self.redis_client:
                self.redis_client.close()
            logger.info("Redis广播服务已停止")
    
    async def handle_redis_message(self, message_data: str):
        """处理Redis消息"""
        try:
            message = json.loads(message_data)
            message_type = message.get('type')
            
            logger.info(f"收到Redis广播消息: {message_type}")
            
            if message_type == 'device_energy_update':
                await self.broadcast_energy_update(message)
            elif message_type == 'device_status_update':
                await self.broadcast_status_update(message)
            elif message_type == 'system_message':
                await self.broadcast_system_message(message)
            else:
                logger.warning(f"未知的消息类型: {message_type}")
                
        except json.JSONDecodeError as e:
            logger.error(f"解析Redis消息失败: {e}")
        except Exception as e:
            logger.error(f"处理Redis消息时出错: {e}")
    
    async def broadcast_energy_update(self, message: Dict[str, Any]):
        """广播能源数据更新"""
        try:
            device_id = message.get('device_id')
            data = message.get('data', {})
            
            # 使用WebSocket管理器广播
            await websocket_manager.broadcast_device_energy_update(device_id, data)
            logger.info(f"WebSocket广播能源数据成功: {device_id}")
            
        except Exception as e:
            logger.error(f"WebSocket广播能源数据失败: {e}")
    
    async def broadcast_status_update(self, message: Dict[str, Any]):
        """广播设备状态更新"""
        try:
            device_id = message.get('device_id')
            data = message.get('data', {})
            
            await websocket_manager.broadcast_device_status_update(device_id, data)
            logger.info(f"WebSocket广播设备状态成功: {device_id}")
            
        except Exception as e:
            logger.error(f"WebSocket广播设备状态失败: {e}")
    
    async def broadcast_system_message(self, message: Dict[str, Any]):
        """广播系统消息"""
        try:
            message_type = message.get('message_type')
            content = message.get('content')
            level = message.get('level', 'info')
            
            await websocket_manager.broadcast_system_message(message_type, content, level)
            logger.info(f"WebSocket广播系统消息成功: {message_type}")
            
        except Exception as e:
            logger.error(f"WebSocket广播系统消息失败: {e}")
    
    def stop(self):
        """停止广播服务"""
        logger.info("停止Redis WebSocket广播服务...")
        self.running = False

async def main():
    """主函数"""
    config = {
        'redis_url': os.getenv('REDIS_URL', 'redis://localhost:6379/0')
    }
    
    broadcaster = RedisWebSocketBroadcaster(config)
    
    try:
        await broadcaster.start()
    except KeyboardInterrupt:
        logger.info("接收到中断信号，正在停止...")
    except Exception as e:
        logger.error(f"广播服务运行失败: {e}")
    finally:
        broadcaster.stop()

if __name__ == "__main__":
    asyncio.run(main())
