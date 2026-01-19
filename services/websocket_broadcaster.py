#!/usr/bin/env python3
"""
WebSocket广播服务
监听Kafka消息并实时推送到WebSocket客户端
"""

import json
import logging
import os
import sys
import asyncio
from datetime import datetime
from typing import Dict, Any, Optional

import redis
import json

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

class WebSocketBroadcaster:
    """WebSocket广播服务"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.redis_client = None
        self.running = False
        
    def initialize_redis_client(self):
        """初始化Kafka消费者"""
        try:
            kafka_config = {
                'bootstrap_servers': [self.config['kafka_bootstrap_servers']],
                'group_id': 'websocket_broadcaster',
                'auto_offset_reset': 'latest',
                'enable_auto_commit': True,
                'value_deserializer': lambda x: json.loads(x.decode('utf-8')),
                'consumer_timeout_ms': 1000
            }
            
            self.consumer = KafkaConsumer(
                'device_events',
                'energy_data',
                **kafka_config
            )
            
            logger.info("Kafka消费者初始化成功")
            return True
            
        except Exception as e:
            logger.error(f"Kafka消费者初始化失败: {e}")
            return False
    
    async def start_broadcasting(self):
        """开始广播服务"""
        if not self.initialize_kafka_consumer():
            return False
        
        self.running = True
        logger.info("WebSocket广播服务启动")
        
        try:
            while self.running:
                try:
                    # 轮询Kafka消息
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    if message_batch:
                        for topic_partition, messages in message_batch.items():
                            for message in messages:
                                await self.process_message(topic_partition.topic, message.value)
                    
                except Exception as e:
                    logger.error(f"处理消息时出错: {e}")
                    await asyncio.sleep(1)
                    
        except KeyboardInterrupt:
            logger.info("收到中断信号，正在停止广播服务...")
        finally:
            self.stop_broadcasting()
    
    async def process_message(self, topic: str, message_data: Dict[str, Any]):
        """处理Kafka消息并广播到WebSocket客户端"""
        try:
            if topic == 'energy_data':
                await self.broadcast_energy_data(message_data)
            elif topic == 'device_events':
                await self.broadcast_device_event(message_data)
                
        except Exception as e:
            logger.error(f"处理消息失败: {e}")
    
    async def broadcast_energy_data(self, energy_data: Dict[str, Any]):
        """广播能源数据"""
        try:
            device_id = energy_data.get('device_id')
            if not device_id:
                return
            
            # 构建广播数据
            broadcast_data = {
                "timestamp": energy_data.get('timestamp'),
                "current": energy_data.get('current'),
                "total_current": energy_data.get('total_current'),
                "power": energy_data.get('power'),
                "total_power": energy_data.get('total_power'),
                "voltage": energy_data.get('voltage'),
                "power_factor": energy_data.get('power_factor'),
                "energy": energy_data.get('energy'),
                "raw_data": energy_data.get('raw_data')
            }
            
            # 广播到所有WebSocket客户端
            await websocket_manager.broadcast_device_energy_update(device_id, broadcast_data)
            
            logger.debug(f"已广播设备 {device_id} 的能源数据")
            
        except Exception as e:
            logger.error(f"广播能源数据失败: {e}")
    
    async def broadcast_device_event(self, device_event: Dict[str, Any]):
        """广播设备事件"""
        try:
            device_id = device_event.get('device_id')
            if not device_id:
                return
            
            # 构建广播数据
            broadcast_data = {
                "timestamp": device_event.get('timestamp'),
                "event_type": device_event.get('event_type'),
                "device_status": device_event.get('device_status'),
                "device_name": device_event.get('device_name'),
                "application_id": device_event.get('application_id'),
                "application_name": device_event.get('application_name'),
                "ipso_version": device_event.get('ipso_version'),
                "raw_data": device_event.get('raw_data')
            }
            
            # 广播到所有WebSocket客户端
            await websocket_manager.broadcast_device_status_update(device_id, broadcast_data)
            
            logger.debug(f"已广播设备 {device_id} 的状态事件")
            
        except Exception as e:
            logger.error(f"广播设备事件失败: {e}")
    
    def stop_broadcasting(self):
        """停止广播服务"""
        self.running = False
        if self.consumer:
            self.consumer.close()
        logger.info("WebSocket广播服务已停止")

async def main():
    """主函数"""
    # 配置参数
    config = {
        'kafka_bootstrap_servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
    }
    
    # 创建广播服务
    broadcaster = WebSocketBroadcaster(config)
    
    try:
        # 启动广播服务
        await broadcaster.start_broadcasting()
    except Exception as e:
        logger.error(f"广播服务运行失败: {e}")
    finally:
        broadcaster.stop_broadcasting()

if __name__ == "__main__":
    asyncio.run(main())
