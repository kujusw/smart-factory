#!/usr/bin/env python3
"""
基于Redis的WebSocket广播服务
用于跨进程通信
"""

import json
import logging
import redis
import os
from datetime import datetime
from typing import Dict, Any

logger = logging.getLogger(__name__)

class RedisBroadcaster:
    """基于Redis的广播服务"""
    
    def __init__(self, redis_url: str = None):
        if redis_url is None:
            redis_url = os.getenv('REDIS_URL', 'redis://localhost:6379/0')
        
        try:
            self.redis_client = redis.from_url(redis_url, decode_responses=True)
            # 测试连接
            self.redis_client.ping()
            logger.info("Redis连接成功")
        except Exception as e:
            logger.error(f"Redis连接失败: {e}")
            self.redis_client = None
    
    def broadcast_energy_data(self, device_id: str, current: float, power: float = None):
        """广播能源数据到Redis频道"""
        if not self.redis_client:
            logger.error("Redis客户端未初始化")
            return False
        
        try:
            message = {
                "type": "device_energy_update",
                "device_id": device_id,
                "data": {
                    "device_id": device_id,
                    "current": current,
                    "power": power,
                    "timestamp": datetime.utcnow().isoformat()
                },
                "timestamp": datetime.utcnow().isoformat()
            }
            
            # 发布到Redis频道
            channel = "websocket_broadcast"
            self.redis_client.publish(channel, json.dumps(message, ensure_ascii=False))
            
            logger.info(f"Redis广播能源数据成功: {device_id}, current={current}, power={power}")
            return True
            
        except Exception as e:
            logger.error(f"Redis广播失败: {e}")
            return False
    
    def broadcast_device_status(self, device_id: str, status_data: Dict[str, Any]):
        """广播设备状态到Redis频道"""
        if not self.redis_client:
            logger.error("Redis客户端未初始化")
            return False
        
        try:
            message = {
                "type": "device_status_update",
                "device_id": device_id,
                "data": status_data,
                "timestamp": datetime.utcnow().isoformat()
            }
            
            channel = "websocket_broadcast"
            self.redis_client.publish(channel, json.dumps(message, ensure_ascii=False))
            
            logger.info(f"Redis广播设备状态成功: {device_id}")
            return True
            
        except Exception as e:
            logger.error(f"Redis广播设备状态失败: {e}")
            return False
    
    def broadcast_system_message(self, message_type: str, content: str, level: str = "info"):
        """广播系统消息到Redis频道"""
        if not self.redis_client:
            logger.error("Redis客户端未初始化")
            return False
        
        try:
            message = {
                "type": "system_message",
                "message_type": message_type,
                "content": content,
                "level": level,
                "timestamp": datetime.utcnow().isoformat()
            }
            
            channel = "websocket_broadcast"
            self.redis_client.publish(channel, json.dumps(message, ensure_ascii=False))
            
            logger.info(f"Redis广播系统消息成功: {message_type}")
            return True
            
        except Exception as e:
            logger.error(f"Redis广播系统消息失败: {e}")
            return False

# 全局实例
redis_broadcaster = RedisBroadcaster()
